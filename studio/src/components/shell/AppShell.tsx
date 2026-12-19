import { Outlet } from 'react-router-dom';
import { Sidebar } from './Sidebar';
import { AppHeader } from './AppHeader';

export function AppShell() {
  return (
    <div className="vs-app flex h-screen w-screen overflow-hidden">
      <a href="#main-content" className="vs-skip-link">
        跳到主内容
      </a>
      <Sidebar />
      <main id="main-content" tabIndex={-1} className="vs-main outline-none">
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
