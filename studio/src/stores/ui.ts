import { create } from 'zustand';

interface UiState {
  sidebarCollapsed: boolean;
  toggleSidebar: () => void;
  historyFilter: string;
  setHistoryFilter: (value: string) => void;
  agentId: string;
  setAgentId: (id: string) => void;
}

export const useUiStore = create<UiState>((set) => ({
  sidebarCollapsed: false,
  toggleSidebar: () => set((s) => ({ sidebarCollapsed: !s.sidebarCollapsed })),
  historyFilter: '全部',
  setHistoryFilter: (value) => set({ historyFilter: value }),
  agentId: 'vela-analyst',
  setAgentId: (id) => set({ agentId: id }),
}));
