import { create } from 'zustand';
import {
  studioApi,
  type ArtifactDto,
  type RunDto,
  type ScheduledTaskDto,
  type ScheduledTemplateDto,
  type SkillDto,
  type TemplateDto,
} from '../api/studio.ts';

interface StudioState {
  /** BFF 是否可用；不可用时显示连接错误 */
  available: boolean;
  probed: boolean;
  busy: boolean;
  error: string | null;

  scheduledTemplates: ScheduledTemplateDto[];
  tasks: ScheduledTaskDto[];
  runs: RunDto[];
  artifacts: ArtifactDto[];
  artifactsCursor: string | null;
  skills: SkillDto[];
  skillsTotal: number;
  skillsCursor: string | null;
  categories: string[];
  templates: TemplateDto[];

  probe: () => Promise<boolean>;
  loadScheduled: () => Promise<void>;
  loadArtifacts: (
    params?: { limit?: number; cursor?: string },
    options?: { append?: boolean },
  ) => Promise<void>;
  loadSkills: (
    params?: { tab?: string; category?: string; q?: string; limit?: number },
    options?: { append?: boolean },
  ) => Promise<void>;
  loadTemplates: (params?: { tab?: string; q?: string }) => Promise<void>;

  createTask: (body: {
    name: string;
    agentId: string;
    agentName?: string;
    cron: string;
    prompt: string;
  }) => Promise<boolean>;
  patchTask: (id: string, body: Record<string, unknown>) => Promise<boolean>;
  deleteTask: (id: string) => Promise<boolean>;
  runTask: (id: string) => Promise<boolean>;

  uploadArtifact: (file: File) => Promise<boolean>;
  downloadArtifact: (artifact: ArtifactDto) => Promise<boolean>;
  deleteArtifact: (id: string) => Promise<boolean>;

  createSkill: (body: { name: string; description: string; tags?: string[] }) => Promise<boolean>;
  deleteSkill: (id: string) => Promise<boolean>;

  createTemplate: (body: { title: string; summary: string; category: string }) => Promise<boolean>;
  useTemplate: (id: string) => Promise<boolean>;
  patchTemplate: (id: string, body: Record<string, unknown>) => Promise<boolean>;
  deleteTemplate: (id: string) => Promise<boolean>;
}

function message(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export const useStudio = create<StudioState>((set, get) => {
  const run = async (fn: () => Promise<void>): Promise<boolean> => {
    set({ busy: true, error: null });
    try {
      await fn();
      return true;
    } catch (error) {
      set({ error: message(error) });
      return false;
    } finally {
      set({ busy: false });
    }
  };

  const loadScheduledData = async () => {
    const [templates, tasks, runs] = await Promise.all([
      studioApi.scheduledTemplates(),
      studioApi.tasks(),
      studioApi.runs(),
    ]);
    set({
      scheduledTemplates: templates.items,
      tasks: tasks.items,
      runs: runs.items,
    });
  };

  return {
    available: false,
    probed: false,
    busy: false,
    error: null,

    scheduledTemplates: [],
    tasks: [],
    runs: [],
    artifacts: [],
    artifactsCursor: null,
    skills: [],
    skillsTotal: 0,
    skillsCursor: null,
    categories: [],
    templates: [],

    probe: async () => {
      if (get().probed) return get().available;
      try {
        const health = await studioApi.health();
        if (health?.status !== 'ok' || !health.schema) throw new Error('Invalid Studio health response');
        set({ available: true, probed: true, error: null });
      } catch {
        set({ available: false, probed: true, error: '无法连接 Studio 后端，请检查服务后重试。' });
      }
      return get().available;
    },

    loadScheduled: () => run(loadScheduledData).then(() => undefined),

    loadArtifacts: (params = {}, options = {}) =>
      run(async () => {
        const { items, nextCursor } = await studioApi.artifacts({
          limit: params.limit ?? 20,
          cursor: options.append ? (params.cursor ?? get().artifactsCursor ?? undefined) : undefined,
        });
        set((state) => ({
          artifacts: options.append ? [...state.artifacts, ...items] : items,
          artifactsCursor: nextCursor,
        }));
      }).then(() => undefined),

    loadSkills: (params = {}, options = {}) =>
      run(async () => {
        const [list, categories] = await Promise.all([
          studioApi.skills({
            ...params,
            limit: params.limit ?? 8,
            cursor: options.append ? (get().skillsCursor ?? undefined) : undefined,
          }),
          options.append ? Promise.resolve(null) : studioApi.skillCategories(),
        ]);
        set((state) => ({
          skills: options.append ? [...state.skills, ...list.items] : list.items,
          skillsTotal: list.total,
          skillsCursor: list.nextCursor,
          categories: categories ? categories.items : state.categories,
        }));
      }).then(() => undefined),

    loadTemplates: (params = {}) =>
      run(async () => {
        const { items } = await studioApi.templates(params);
        set({ templates: items });
      }).then(() => undefined),

    createTask: (body) =>
      run(async () => {
        await studioApi.createTask(body);
        await get().loadScheduled();
      }),

    patchTask: (id, body) =>
      run(async () => {
        await studioApi.patchTask(id, body);
        await get().loadScheduled();
      }),

    deleteTask: (id) =>
      run(async () => {
        await studioApi.deleteTask(id);
        await get().loadScheduled();
      }),

    runTask: (id) =>
      run(async () => {
        // Refresh tasks + runs after runNow completes, whether the trigger succeeded or failed.
        let primaryError: unknown;
        try {
          await studioApi.runTask(id);
        } catch (error) {
          primaryError = error;
        }
        try {
          await loadScheduledData();
        } catch (error) {
          if (primaryError === undefined) primaryError = error;
        }
        if (primaryError !== undefined) throw primaryError;
      }),

    uploadArtifact: (file) =>
      run(async () => {
        await studioApi.uploadArtifact(file);
        const { items, nextCursor } = await studioApi.artifacts({ limit: 20 });
        set({ artifacts: items, artifactsCursor: nextCursor });
      }),

    downloadArtifact: (artifact) =>
      run(async () => {
        const { blob, filename } = await studioApi.downloadArtifact(artifact.id);
        const url = URL.createObjectURL(blob);
        const link = document.createElement('a');
        link.href = url;
        link.download = filename ?? artifact.name ?? artifact.id;
        document.body.appendChild(link);
        link.click();
        link.remove();
        URL.revokeObjectURL(url);
      }),

    deleteArtifact: (id) =>
      run(async () => {
        await studioApi.deleteArtifact(id);
        const { items, nextCursor } = await studioApi.artifacts({ limit: 20 });
        set({ artifacts: items, artifactsCursor: nextCursor });
      }),

    createSkill: (body) =>
      run(async () => {
        await studioApi.createSkill(body);
      }),

    deleteSkill: (id) =>
      run(async () => {
        await studioApi.deleteSkill(id);
      }),

    createTemplate: (body) =>
      run(async () => {
        await studioApi.createTemplate(body);
      }),

    useTemplate: (id) =>
      run(async () => {
        const { template } = await studioApi.useTemplate(id);
        set((state) => ({
          templates: state.templates.map((item) => (item.id === id ? template : item)),
        }));
      }),

    patchTemplate: (id, body) =>
      run(async () => {
        const { template } = await studioApi.patchTemplate(id, body);
        set((state) => ({
          templates: state.templates.map((item) => (item.id === id ? template : item)),
        }));
      }),

    deleteTemplate: (id) =>
      run(async () => {
        await studioApi.deleteTemplate(id);
        set((state) => ({ templates: state.templates.filter((item) => item.id !== id) }));
      }),
  };
});
