// Runs inside an agent tab, in the extension's isolated world, which the page's own scripts
// cannot reach. Self-contained, as `pageAgent` is: the browser serializes it.

/** Who drives the tab, and what they are doing. The worker owns it and pushes each change. */
export interface HudState {
  /** `unclaimed`: the user handed the tab over and no agent has taken it yet. */
  readonly owner: "agent" | "unclaimed";
  readonly environmentLabel: string;
  /** The operation running now, or nothing while the agent is idle. */
  readonly activity?: string;
}

export type HudCommand =
  /** `nonce` proves a "take back" came from the badge the worker drew in this tab. */
  | { readonly kind: "show"; readonly state: HudState; readonly nonce: string }
  /** Out of sight and out of the pointer's way, while the agent looks at or clicks the page. */
  | { readonly kind: "hide"; readonly hidden: boolean }
  | { readonly kind: "remove" };

/** The message the badge sends the worker when the user presses "Take back". */
export const HUD_TAKE_BACK = "t3-agent-hud:take-back";

export function pageHud(command: HudCommand, takeBackMessage: string): void {
  interface Mounted {
    readonly host: HTMLElement;
    readonly badge: HTMLElement;
    readonly environment: HTMLElement;
    readonly activity: HTMLElement;
    nonce: string;
  }
  const store = window as unknown as { __t3AgentHud?: Mounted };

  const mount = (): Mounted => {
    const host = document.createElement("div");
    host.setAttribute("data-t3-agent-hud", "");
    const root = host.attachShadow({ mode: "closed" });
    const css = `
      :host { all: initial !important; position: fixed !important; right: 12px !important;
        bottom: 12px !important; z-index: 2147483647 !important; }
      .badge { display: flex; align-items: center; gap: 10px; max-width: 320px;
        padding: 8px 8px 8px 12px; border-radius: 10px; background: #18181b; color: #fafafa;
        border: 1px solid rgba(255, 255, 255, 0.28); box-shadow: 0 4px 16px rgba(0, 0, 0, 0.35);
        font: 12px/1.35 system-ui, sans-serif; }
      .badge[hidden] { display: none; }
      .text { display: flex; flex-direction: column; min-width: 0; }
      .text > * { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
      .title { font-weight: 600; }
      .environment { color: #a1a1aa; font-weight: 400; }
      button { flex: none; padding: 5px 9px; border-radius: 6px; border: 0; cursor: pointer;
        background: #fafafa; color: #18181b; font: inherit; font-weight: 600; }
      button:focus-visible { outline: 2px solid #60a5fa; outline-offset: 2px; }
    `;
    try {
      const sheet = new CSSStyleSheet();
      sheet.replaceSync(css);
      root.adoptedStyleSheets = [sheet];
    } catch {
      // A browser that refuses an isolated world's stylesheet; the page's policy may block this.
      root.appendChild(document.createElement("style")).textContent = css;
    }
    const element = (tag: string, className: string, parent: Node, text = "") => {
      const made = document.createElement(tag);
      made.className = className;
      made.textContent = text;
      return parent.appendChild(made);
    };
    const badge = element("div", "badge", root);
    badge.setAttribute("role", "status");
    const text = element("div", "text", badge);
    const title = element("span", "title", text, "T3 Code agent");
    const environment = element("span", "environment", title);
    const activity = element("span", "activity", text);
    const mounted: Mounted = { host, badge, environment, activity, nonce: "" };
    const takeBack = element("button", "", badge, "Take back");
    takeBack.addEventListener("click", (event) => {
      // A click the page or the agent scripted is not the user's.
      if (!event.isTrusted) return;
      const scope = globalThis as unknown as Record<
        "browser" | "chrome",
        { runtime: { sendMessage(message: unknown): unknown } } | undefined
      >;
      void (scope.browser ?? scope.chrome)?.runtime.sendMessage({
        type: takeBackMessage,
        nonce: mounted.nonce,
      });
    });
    return mounted;
  };

  if (command.kind === "remove") {
    store.__t3AgentHud?.host.remove();
    delete store.__t3AgentHud;
    return;
  }
  if (command.kind === "hide") {
    if (store.__t3AgentHud !== undefined) store.__t3AgentHud.badge.hidden = command.hidden;
    return;
  }
  const mounted = (store.__t3AgentHud ??= mount());
  mounted.nonce = command.nonce;
  mounted.environment.textContent = ` · ${command.state.environmentLabel}`;
  mounted.activity.textContent =
    command.state.owner === "unclaimed"
      ? "Waiting for an agent"
      : (command.state.activity ?? "Idle");
  // A page that rewrites its document takes the badge out with the rest.
  if (!mounted.host.isConnected) document.documentElement.appendChild(mounted.host);
}
