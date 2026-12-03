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
}

/** Agent chat (POST /agent/chat). The conversation id from the first answer keeps the context. */
export function ChatView({ draft, onDraftChange }: Props) {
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
    input.current?.focus();
  }, []);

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
        e instanceof ApiError && e.status === 501
          ? "The agent is not available yet (the API answers 501)."
          : e instanceof ApiError
            ? `The agent could not answer: ${e.message}`
            : "Cannot reach the API. Is the core profile running?";
      setMessages((m) => [...m, { role: "error", text }]);
    } finally {
      setPending(false);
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
            <h2>Ask about vessels, ports and ETAs</h2>
            <p className="muted">
              Answers come from live AIS, MARLEY predictions, port arrivals and Frost weather. The agent cites its
              data and says when data is missing.
            </p>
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
        {pending && <div className="message agent pending">Thinking…</div>}
        <div ref={bottom} />
      </div>
      <form onSubmit={onSubmit}>
        <textarea
          ref={input}
          value={draft}
          rows={2}
          maxLength={2000}
          placeholder="Ask a question…"
          onChange={(e) => onDraftChange(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !e.shiftKey) onSubmit(e);
          }}
        />
        <button className="primary" type="submit" disabled={pending || !draft.trim()}>
          Send
        </button>
      </form>
    </div>
  );
}
