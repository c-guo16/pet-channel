import resolve from '@rollup/plugin-node-resolve';
import commonjs from '@rollup/plugin-commonjs';
import typescript from '@rollup/plugin-typescript';

export default {
  input: 'src/plugin.ts',
  output: [
    {
      file: 'index.cjs.js',
      format: 'cjs',
      sourcemap: true,
    },
    {
      file: 'index.esm.js',
      format: 'esm',
      sourcemap: true,
    },
  ],
  external: ['http', 'fs', 'path', 'os', 'ws', 'crypto', 'sharp', 'better-sqlite3'],
  plugins: [
    resolve(),
    commonjs(),
    typescript({
      tsconfig: './tsconfig.json',
      declaration: true,
      declarationDir: '.',
    }),
  ],
};
