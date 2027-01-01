import { Route, Routes } from 'react-router-dom';
import { Layout } from './components/Layout';
import { PlaygroundPage } from './pages/PlaygroundPage';
import { RequestsPage } from './pages/RequestsPage';
import { RequestDetailPage } from './pages/RequestDetailPage';
import { CallbackDeadLettersPage } from './pages/CallbackDeadLettersPage';
import { AuditEventsPage } from './pages/AuditEventsPage.js';
import { AgentsPage } from './pages/AgentsPage';
import { AdminPage } from './pages/AdminPage';

export default function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route path="/" element={<PlaygroundPage />} />
        <Route path="/requests" element={<RequestsPage />} />
        <Route path="/requests/:id" element={<RequestDetailPage />} />
        <Route path="/callback-dead-letters" element={<CallbackDeadLettersPage />} />
        <Route path="/audit-events" element={<AuditEventsPage />} />
        <Route path="/agents" element={<AgentsPage />} />
        <Route path="/admin" element={<AdminPage />} />
        <Route
          path="*"
          element={<div className="text-sm text-muted-foreground">页面不存在。</div>}
        />
      </Route>
    </Routes>
  );
}
