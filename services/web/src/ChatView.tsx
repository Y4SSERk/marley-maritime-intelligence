import { type FormEvent, useEffect, useRef, useState } from "react";
import { api, ApiError } from "./api";

interface Message {
  role: "user" | "agent" | "error";
  text: string;
  sources?: string[];
}

const EXAMPLES = [
  "Which vessels are expected in Bergen in the next 24 hours?",
  "What is the weather on the route of the vessel heading to Stavanger?",
  "Why is the predicted ETA different from the AIS ETA?",
];

interface Props {
  draft: string;
  onDraftChange: (text: string) => void;
  /** Panel visible: focus the input whenever it opens. */
  open: boolean;
  /** Called when an answer (or error) arrives, so a closed widget can show an unread dot. */
  onReply?: () => void;
}

/** Agent chat (POST /agent/chat). The conversation id from the first answer keeps the context. */
export function ChatView({ draft, onDraftChange, open, onReply }: Props) {
  const [messages, setMessages] = useState<Message[]>([]);
  const [conversationId, setConversationId] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const bottom = useRef<HTMLDivElement>(null);
  const input = useRef<HTMLTextAreaElement>(null);

  // Block bodies: scroll and focus methods may return a Promise, which React would take for a cleanup.
  useEffect(() => {
    bottom.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages, pending]);
  useEffect(() => {
    if (open) input.current?.focus();
  }, [open]);

  async function send(text: string) {
    const question = text.trim();
    if (!question || pending) return;
    onDraftChange("");
    setMessages((m) => [...m, { role: "user", text: question }]);
    setPending(true);
    try {
      const reply = await api.chat(question, conversationId);
      setConversationId(reply.conversation_id);
      setMessages((m) => [...m, { role: "agent", text: reply.answer, sources: reply.sources }]);
    } catch (e) {
      const text =
        e instanceof ApiError && e.status === 503
          ? `The agent is offline: ${e.message}`
          : e instanceof ApiError
            ? `The agent could not answer: ${e.message}`
            : "Cannot reach the API. Is the core profile running?";
      setMessages((m) => [...m, { role: "error", text }]);
    } finally {
      setPending(false);
      onReply?.();
    }
  }

  function onSubmit(e: FormEvent) {
    e.preventDefault();
    void send(draft);
  }

  return (
    <div className="chat">
      <div className="messages" aria-live="polite">
        {messages.length === 0 && (
          <div className="intro">
            <h2>Ask about vessels, ports and weather</h2>
            <p>Answers come from live AIS positions, arrival predictions and Frost weather, with their sources.</p>
            <div className="examples">
              {EXAMPLES.map((example) => (
                <button key={example} onClick={() => void send(example)}>
                  {example}
                </button>
              ))}
            </div>
          </div>
        )}
        {messages.map((message, i) => (
          <div key={i} className={`message ${message.role}`}>
            <p>{message.text}</p>
            {message.sources && message.sources.length > 0 && (
              <p className="sources">Sources: {message.sources.join(" · ")}</p>
            )}
          </div>
        ))}
        {pending && <Pending />}
        <div ref={bottom} />
      </div>
      <form onSubmit={onSubmit}>
        <textarea
          ref={input}
          value={draft}
          rows={1}
          maxLength={2000}
          placeholder="Ask a question"
          onChange={(e) => onDraftChange(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !e.shiftKey) onSubmit(e);
          }}
        />
        <button className="send" type="submit" disabled={pending || !draft.trim()} aria-label="Send" title="Send">
          <svg viewBox="0 0 24 24" width="18" height="18" aria-hidden>
            <path d="M3 11.5 20.5 4 14 21l-2.6-7.2L3 11.5Z" fill="currentColor" />
          </svg>
        </button>
      </form>
    </div>
  );
}

/** Typing dots; after a few seconds, say what is happening and for how long (local models are slow). */
function Pending() {
  const [seconds, setSeconds] = useState(0);
  useEffect(() => {
    const start = Date.now();
    const timer = window.setInterval(() => setSeconds(Math.floor((Date.now() - start) / 1000)), 1000);
    return () => window.clearInterval(timer);
  }, []);
  return (
    <div className="message agent pending" aria-label="Thinking">
      <span className="typing">
        <i />
        <i />
        <i />
      </span>
      {seconds >= 4 && <p className="pending-note">Reading your question, {seconds} s…</p>}
    </div>
  );
}

/** Floating assistant: a launcher button in the bottom-right corner that opens the chat panel.
 * The chat stays mounted while closed, so the conversation survives closing and reopening. */
export function ChatWidget({
  open,
  onOpenChange,
  draft,
  onDraftChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  draft: string;
  onDraftChange: (text: string) => void;
}) {
  const [unread, setUnread] = useState(false);
  const openRef = useRef(open);
  openRef.current = open;

  useEffect(() => {
    if (open) setUnread(false);
  }, [open]);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape" && openRef.current) onOpenChange(false);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onOpenChange]);

  return (
    <div className={`assistant ${open ? "open" : ""}`}>
      <section className="assistant-panel" aria-label="Assistant" hidden={!open}>
        <header className="assistant-head">
          <span className="assistant-avatar" aria-hidden>
            <svg viewBox="0 0 24 24" width="18" height="18" aria-hidden>
              <rect width="24" height="24" rx="6" fill="currentColor" />
              <path d="M12 4.5 15 12h-6Z" fill="#fff" />
              <path d="M12 19.5 9 12h6Z" fill="#fff" opacity="0.45" />
            </svg>
          </span>
          <strong>Assistant</strong>
          <button className="assistant-close" onClick={() => onOpenChange(false)} aria-label="Minimise assistant" title="Minimise">
            <svg viewBox="0 0 24 24" width="18" height="18" aria-hidden>
              <path d="M6 9l6 6 6-6" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" />
            </svg>
          </button>
        </header>
        <ChatView
          draft={draft}
          onDraftChange={onDraftChange}
          open={open}
          onReply={() => {
            if (!openRef.current) setUnread(true);
          }}
        />
      </section>
      <button
        className="assistant-launcher"
        onClick={() => onOpenChange(!open)}
        aria-label={open ? "Close assistant" : "Open assistant"}
        aria-expanded={open}
        title={open ? "Close assistant" : "Ask the assistant"}
      >
        {open ? (
          <svg viewBox="0 0 24 24" width="22" height="22" aria-hidden>
            <path d="M6 6l12 12M18 6 6 18" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" />
          </svg>
        ) : (
          <svg viewBox="0 0 24 24" width="24" height="24" aria-hidden>
            <path
              d="M4.5 6A2.5 2.5 0 0 1 7 3.5h10A2.5 2.5 0 0 1 19.5 6v7.5A2.5 2.5 0 0 1 17 16h-6.5l-4 3.5V16H7a2.5 2.5 0 0 1-2.5-2.5V6Z"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.7"
              strokeLinejoin="round"
            />
          </svg>
        )}
        {unread && !open && <span className="assistant-unread" aria-label="New answer" />}
      </button>
    </div>
  );
}
