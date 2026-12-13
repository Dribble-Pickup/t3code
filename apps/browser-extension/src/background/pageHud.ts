// Runs inside an agent tab, in the extension's isolated world, which the page's own scripts
// cannot reach. Self-contained, as `pageAgent` is: the browser serializes it.

/** Who drives the tab, and what they are doing. The worker owns it and pushes each change. */
export interface HudState {
  /**
   * `unclaimed`: the user handed the tab over and no agent has taken it yet. `you`: the agent
   * asked the user to act in the tab, and waits for them to hand it back.
   */
  readonly owner: "agent" | "unclaimed" | "you";
  readonly environmentLabel: string;
  /** What the agent asked of the user, while the tab is theirs. */
  readonly reason?: string;
  /** The operation running now, or nothing while the agent is idle. */
  readonly activity?: string;
}

export type HudCommand =
  /** `nonce` proves a "take back" came from the badge the worker drew in this tab. */
  | { readonly kind: "show"; readonly state: HudState; readonly nonce: string }
  /** Out of sight and out of the pointer's way, while the agent looks at or clicks the page. */
  | { readonly kind: "hide"; readonly hidden: boolean }
  | { readonly kind: "remove" };

/** The messages the badge sends the worker when the user presses "Take back" or "Hand back". */
export const HUD_TAKE_BACK = "t3-agent-hud:take-back";
export const HUD_HAND_BACK = "t3-agent-hud:hand-back";

export function pageHud(
  command: HudCommand,
  takeBackMessage: string,
  handBackMessage: string,
): void {
  interface Mounted {
    readonly host: HTMLElement;
    readonly badge: HTMLElement;
    readonly environment: HTMLElement;
    readonly activity: HTMLElement;
    readonly name: Text;
    readonly handBack: HTMLElement;
    readonly takeBack: HTMLElement;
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
      .badge.you { align-items: flex-end; border-color: #fbbf24; }
      .badge.you .activity { white-space: normal; display: -webkit-box; -webkit-box-orient: vertical;
        -webkit-line-clamp: 4; overflow-wrap: anywhere; }
      .buttons { display: flex; flex: none; flex-direction: column; gap: 6px; }
      button[hidden] { display: none; }
      button.quiet { background: transparent; color: #fafafa;
        box-shadow: inset 0 0 0 1px rgba(255, 255, 255, 0.28); font-weight: 400; }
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
    const title = element("span", "title", text);
    const name = title.appendChild(document.createTextNode(""));
    const environment = element("span", "environment", title);
    const activity = element("span", "activity", text);
    const buttons = element("div", "buttons", badge);
    const handBack = element("button", "", buttons, "Hand back");
    const takeBack = element("button", "", buttons, "Take back");
    const mounted: Mounted = {
      host,
      badge,
      environment,
      activity,
      name,
      handBack,
      takeBack,
      nonce: "",
    };
    const press = (button: HTMLElement, type: string) =>
      button.addEventListener("click", (event) => {
        // A click the page or the agent scripted is not the user's.
        if (!event.isTrusted) return;
        const scope = globalThis as unknown as Record<
          "browser" | "chrome",
          { runtime: { sendMessage(message: unknown): unknown } } | undefined
        >;
        void (scope.browser ?? scope.chrome)?.runtime.sendMessage({ type, nonce: mounted.nonce });
      });
    press(handBack, handBackMessage);
    press(takeBack, takeBackMessage);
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
  const { owner } = command.state;
  mounted.badge.classList.toggle("you", owner === "you");
  mounted.name.data = owner === "you" ? "The agent needs you" : "T3 Code agent";
  mounted.handBack.hidden = owner !== "you";
  mounted.takeBack.classList.toggle("quiet", owner === "you");
  mounted.activity.textContent =
    owner === "you"
      ? (command.state.reason ?? "")
      : owner === "unclaimed"
        ? "Waiting for an agent"
        : (command.state.activity ?? "Idle");
  // A page that rewrites its document takes the badge out with the rest.
  if (!mounted.host.isConnected) document.documentElement.appendChild(mounted.host);
}
