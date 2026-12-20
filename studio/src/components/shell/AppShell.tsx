import type { CSSProperties } from 'react';
import { Outlet } from 'react-router-dom';
import { SidebarProvider } from '@/components/ui/sidebar';
import { AppSidebar } from './Sidebar';
import { AppHeader } from './AppHeader';

export function AppShell() {
  return (
    <SidebarProvider
      className="app-shell h-screen w-screen overflow-hidden"
      style={
        {
          '--sidebar-width': '280px',
          '--sidebar-width-icon': '60px',
        } as CSSProperties
      }
    >
      <a href="#main-content" className="skip-link">
        跳到主内容
      </a>
      <AppSidebar />
      <main id="main-content" tabIndex={-1} className="app-main min-w-0 flex-1 outline-none">
        <div className="app-card flex h-full flex-col overflow-hidden">
          <AppHeader />
          <div className="scrollbar min-h-0 flex-1 overflow-y-auto">
            <Outlet />
          </div>
        </div>
      </main>
    </SidebarProvider>
  );
}
