import { create } from 'zustand';
import { listAgents } from '../api/client';
import type { Agent } from '../api/types';
import { errorMessage } from '../lib/utils';

interface AgentsState {
  agents: Agent[];
  loading: boolean;
  loaded: boolean;
  error: string;
  load: (token: string) => Promise<void>;
  reset: () => void;
}

export const useAgentsStore = create<AgentsState>((set) => ({
  agents: [],
  loading: false,
  loaded: false,
  error: '',
  load: async (token) => {
    set({ loading: true, error: '' });
    try {
      const response = await listAgents(token);
      set({ agents: response.agents ?? [], loading: false, loaded: true });
    } catch (error) {
      set({ loading: false, loaded: true, error: errorMessage(error) });
    }
  },
  reset: () => set({ agents: [], loading: false, loaded: false, error: '' }),
}));
