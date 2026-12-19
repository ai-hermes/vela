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
    window.dispatchEvent(new CustomEvent('vs:focus-composer'));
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
    window.dispatchEvent(new CustomEvent('vs:focus-composer'));
  };

  if (!agent) {
    return (
      <div className="flex h-full items-center justify-center text-[14px] leading-[22px] text-[#666d77]">
        {ready ? '当前没有可用的智能体' : '加载中…'}
      </div>
    );
  }

  return (
    <div className="flex flex-col items-center pt-[24px]">
      {error && (
        <div className="mb-[12px] w-full max-w-[800px] px-[40px]">
          <div className="rounded-[8px] bg-[#fff8e6] px-[12px] py-[8px] text-[13px] leading-[20px] text-[#8a5a00]">
            {error}
          </div>
        </div>
      )}

      <div className="w-full max-w-[800px] px-[40px] pb-[12px]">
        <Hero agent={agent} />
        <div className="mt-[24px]">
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

      <div className="w-full max-w-[1020px] px-[12px]">
        <TemplateSection onPick={pickTemplate} />
      </div>
    </div>
  );
}
