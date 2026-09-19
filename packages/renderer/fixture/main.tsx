import { createRoot } from "react-dom/client";
import { FixtureApp } from "./FixtureApp.tsx";
import { FixtureController } from "./controller.ts";
import "../src/styles.css";
import "./styles.css";

declare global { interface Window { AsterFixture: FixtureController } }
const controller = new FixtureController();
window.AsterFixture = controller;
const root = createRoot(document.getElementById("root")!);
root.render(<FixtureApp controller={controller} />);
window.addEventListener("pagehide", () => { root.unmount(); controller.close(); }, { once: true });
