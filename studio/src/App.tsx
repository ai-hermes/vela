import { useEffect } from 'react';
import { Navigate, Route, Routes } from 'react-router-dom';
import { useChatStore } from '@/stores/chat';
import { useStudio } from '@/stores/studio';
import { AppShell } from '@/components/shell/AppShell';
import { NewChatPage } from '@/pages/NewChatPage';
import { SessionPage } from '@/pages/SessionPage';
import { ScheduledTaskPage } from '@/pages/ScheduledTaskPage';
import { ArtifactCenterPage } from '@/pages/ArtifactCenterPage';
import { SkillCenterPage } from '@/pages/SkillCenterPage';

export default function App() {
  const init = useChatStore((s) => s.init);

  useEffect(() => {
    void init();
    // 探测 Vela Studio 后端；不可用时各页面回落到演示数据
    void useStudio.getState().probe();
  }, [init]);

  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route path="/" element={<NewChatPage />} />
        <Route path="/session/:id" element={<SessionPage />} />
        <Route path="/scheduled" element={<ScheduledTaskPage />} />
        <Route path="/artifacts" element={<ArtifactCenterPage />} />
        <Route path="/skills" element={<SkillCenterPage />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Route>
    </Routes>
  );
}
