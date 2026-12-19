/// <reference types="vite/client" />

interface ImportMetaEnv {
  /** mock：始终演示数据；vela：强制接控制面；auto（默认）：有 tenant 会话就接控制面 */
  readonly VITE_DATA_SOURCE?: 'mock' | 'vela' | 'auto';
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
