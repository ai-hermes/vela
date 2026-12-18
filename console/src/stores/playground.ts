import { create } from 'zustand';
import type { ProgressSnapshot, Request } from '../api/types';

interface PlaygroundState {
  request: Request | null;
  progress: ProgressSnapshot | null;
  created: boolean | null;
  submitting: boolean;
  following: boolean;
  error: string;
  followError: string;
  setRequest: (request: Request | null) => void;
  setProgress: (progress: ProgressSnapshot | null) => void;
  setCreated: (created: boolean | null) => void;
  setSubmitting: (submitting: boolean) => void;
  setFollowing: (following: boolean) => void;
  setError: (error: string) => void;
  setFollowError: (error: string) => void;
  reset: () => void;
}

export const usePlaygroundStore = create<PlaygroundState>((set) => ({
  request: null,
  progress: null,
  created: null,
  submitting: false,
  following: false,
  error: '',
  followError: '',
  setRequest: (request) => set({ request }),
  setProgress: (progress) => set({ progress }),
  setCreated: (created) => set({ created }),
  setSubmitting: (submitting) => set({ submitting }),
  setFollowing: (following) => set({ following }),
  setError: (error) => set({ error }),
  setFollowError: (followError) => set({ followError }),
  reset: () =>
    set({
      request: null,
      progress: null,
      created: null,
      submitting: false,
      following: false,
      error: '',
      followError: '',
    }),
}));
