import { Outlet } from 'react-router-dom';
import { Sidebar } from './Sidebar';
import { AppHeader } from './AppHeader';

export function AppShell() {
  return (
    <div className="vs-app flex h-screen w-screen overflow-hidden">
      <Sidebar />
      <main className="vs-main">
        <div className="vs-card">
          <AppHeader />
          <div className="vs-content vs-scroll">
            <Outlet />
          </div>
        </div>
      </main>
    </div>
  );
}
