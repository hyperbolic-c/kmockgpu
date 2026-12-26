/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_MOCK_PREVIEW?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
