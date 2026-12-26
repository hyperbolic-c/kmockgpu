/// <reference types="vite/client" />

declare const __KMOCKGPU_MOCK_CAPABLE__: boolean;
declare const __KMOCKGPU_MOCK_DEFAULT__: boolean;

interface ImportMetaEnv {
  readonly VITE_MOCK_PREVIEW?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
