/** Navigation is a host action. No link gets permission to load in the WebView. */
export function safeLink(value: string): string | null {
  if (!value || value.length > 4096 || /[\u0000-\u0020\u007f\\]/u.test(value) || value.startsWith("//")) return null;
  const scheme = /^([a-z][a-z0-9+.-]*):/i.exec(value)?.[1]?.toLowerCase();
  if (scheme && !["http", "https", "mailto"].includes(scheme)) return null;
  if (scheme) {
    try {
      const parsed = new URL(value);
      if ((scheme === "http" || scheme === "https") && (!parsed.hostname || parsed.username || parsed.password)) return null;
    } catch { return null; }
  }
  // Relative paths are resolved by the host against the published source scope.
  return value;
}
