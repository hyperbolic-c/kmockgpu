import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig(({ command, mode }) => {
  const isMockMode = mode === 'mock';

  if (command === 'build' && !isMockMode) {
    if (process.env.VITE_MOCK_PREVIEW === 'true') {
      throw new Error(
        'Refusing production build with VITE_MOCK_PREVIEW=true; use `npm run build:mock` (--mode mock) instead.',
      );
    }
    if (process.env.NODE_ENV === 'development') {
      throw new Error(
        'Refusing production build with NODE_ENV=development; unset NODE_ENV or use `npm run build:mock`.',
      );
    }
  }

  const mockCapable = isMockMode || command === 'serve';
  const mockDefault = isMockMode;

  return {
    plugins: [react()],
    define: {
      __KMOCKGPU_MOCK_CAPABLE__: JSON.stringify(mockCapable),
      __KMOCKGPU_MOCK_DEFAULT__: JSON.stringify(mockDefault),
    },
    server: {
      port: 5173,
      proxy: {
        '/api': {
          target: 'http://127.0.0.1:8080',
          changeOrigin: true,
        },
        '/ui-config.json': {
          target: 'http://127.0.0.1:8080',
          changeOrigin: true,
        },
      },
    },
    build: {
      outDir: isMockMode ? 'dist-mock' : 'dist',
      emptyOutDir: true,
      sourcemap: false,
    },
  };
});
