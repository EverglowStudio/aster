use super::*;

impl Repository {
    /// Replace only this command's rejected, unacknowledged publication suffix.
    /// The bounded failure event and receipt classification commit together, so
    /// reopening can never retry the rejected content or resend external work.
    pub async fn fail_publication(
        &self,
        session: &session::Model,
        event: &SourceEvent,
        terminal: bool,
    ) -> Result<()> {
        let session = session.clone();
        let event = event.clone();
        let encoded = String::from_utf8(bounded_encode(&event, 4096)?).map_err(|_| schema())?;
        self.write(move |tx, s| {
            Box::pin(async move {
                let mut saved = session::Entity::find_by_id(&session.id)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if saved.active_command != session.active_command
                    || saved.assistant_item_id != session.assistant_item_id
                    || saved.thread_id.as_ref() != Some(&event.source.thread_id)
                    || saved.turn_id.as_ref() != Some(&event.source.turn_id)
                {
                    return Err(conflict());
                }
                let command_key = key(&[
                    &s.id,
                    "command",
                    saved.active_command.as_deref().ok_or_else(schema)?,
                ]);
                let mut command = row::Entity::find_by_id(&command_key)
                    .one(tx)
                    .await
                    .map_err(db)?
                    .ok_or_else(schema)?;
                if command.failure.as_deref().map(decode).transpose()?
                    == Some(CommandFailure::Publication)
                {
                    return Err(conflict());
                }
                let pending = outbox::Entity::find()
                    .filter(outbox::Column::CommandKey.eq(&command_key))
                    .all(tx)
                    .await
                    .map_err(db)?;
                let terminal = terminal
                    || pending
                        .iter()
                        .any(|intent| intent.terminal_status.is_some());
                for old in pending {
                    account_publication(s, -1, -(old.event.len() as i64))?;
                    outbox::Entity::delete_by_id(old.id)
                        .exec(tx)
                        .await
                        .map_err(db)?;
                }
                saved.next_source_sequence = i64::try_from(event.sequence)
                    .ok()
                    .and_then(|sequence| sequence.checked_add(1))
                    .ok_or_else(capacity)?;
                save_session(tx, saved).await?;
                account_publication(s, 1, encoded.len() as i64)?;
                let revision = bump(s)?;
                command.status = CommandStatus::OutcomeUnknown.name().into();
                command.failure = Some(json(&CommandFailure::Publication)?);
                command.publication_pending = true;
                command.revision = revision;
                release(s, &mut command)?;
                let item = session.assistant_item_id.ok_or_else(schema)?;
                outbox::Model {
                    id: key(&[&s.id, &item, &event.event_id]),
                    scope: s.id.clone(),
                    conversation_id: session.conversation_id,
                    command_key,
                    item_id: item,
                    sequence: revision,
                    event: encoded,
                    terminal_status: terminal.then(|| CommandStatus::Failed.name().into()),
                }
                .into_active_model()
                .insert(tx)
                .await
                .map_err(db)?;
                command
                    .into_active_model()
                    .reset_all()
                    .update(tx)
                    .await
                    .map_err(db)?;
                Ok(())
            })
        })
        .await
    }
}
