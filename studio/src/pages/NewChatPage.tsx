import { useEffect, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import type { PromptTemplate } from '@/data/types';
import { useChatStore } from '@/stores/chat';
import { useUiStore } from '@/stores/ui';
import { Hero } from '@/components/chat/Hero';
import { PromptComposer } from '@/components/chat/PromptComposer';
import { SceneChips } from '@/components/chat/SceneChips';
import { TemplateSection } from '@/components/chat/TemplateSection';

export function NewChatPage() {
  const [value, setValue] = useState('');
  const [mode, setMode] = useState('general');
  const [submitting, setSubmitting] = useState(false);

  const agentId = useUiStore((s) => s.agentId);
  const agents = useChatStore((s) => s.agents);
  const ready = useChatStore((s) => s.ready);
  const error = useChatStore((s) => s.error);
  const startSession = useChatStore((s) => s.startSession);
  const navigate = useNavigate();

  const agent = agents.find((item) => item.id === agentId) ?? agents[0];

  useEffect(() => {
    window.dispatchEvent(new CustomEvent('studio:focus-composer'));
  }, []);

  const submit = async () => {
    const prompt = value.trim();
    if (!prompt || submitting || !agent) return;
    setSubmitting(true);
    try {
      const id = await startSession(prompt, agent.id);
      setValue('');
      navigate(`/session/${id}`);
    } finally {
      setSubmitting(false);
    }
  };

  const pickTemplate = (template: PromptTemplate) => {
    setValue(template.summary);
    window.dispatchEvent(new CustomEvent('studio:focus-composer'));
  };

  if (!agent) {
    return (
      <div className="flex h-full items-center justify-center text-sm leading-[22px] text-muted-foreground">
        {ready ? '当前没有可用的智能体' : '加载中…'}
      </div>
    );
  }

  return (
    <div className="flex flex-col items-center pt-6">
      {error && (
        <div className="mb-3 w-full max-w-[800px] px-10">
          <div className="rounded-lg bg-[var(--status-warning)]/10 px-3 py-2 text-[13px] leading-5 text-[var(--status-warning)]">
            {error}
          </div>
        </div>
      )}

      <div className="w-full max-w-[800px] px-10 pb-3">
        <Hero agent={agent} />
        <div className="mt-6">
          <PromptComposer
            value={value}
            onChange={setValue}
            onSubmit={() => void submit()}
            mode={mode}
            onModeChange={setMode}
          />
        </div>
        <SceneChips />
      </div>

      <div className="scrollbar w-full max-w-[1020px] overflow-x-auto px-3">
        <div className="min-w-[320px]">
          <TemplateSection onPick={pickTemplate} />
        </div>
      </div>
    </div>
  );
}
