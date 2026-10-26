/** Explicit disposable backend selection shared by real HTTP qualification suites. */
const backend = process.env.GBRAIN_TEST_HTTP_BACKEND ?? 'pglite';
const url = process.env.GBRAIN_TEST_HTTP_DATABASE_URL;
if (!['pglite', 'postgres', 'pooler'].includes(backend)) throw new Error('Explicit HTTP qualification backend is invalid');
if (backend === 'pglite' && url !== undefined) throw new Error('PGLite mode cannot receive a PostgreSQL URL');
if (backend !== 'pglite') {
  const host = backend === 'pooler' ? 'qualification-pooler' : 'qualification-postgres';
  if (url !== `postgresql://postgres:qualification-only@${host}:5432/gbrain_qualification_test`) {
    throw new Error('HTTP PostgreSQL qualification accepts only the disposable private runner database');
  }
}
export const qualificationDatabase = Object.freeze({ backend, url, engine: backend === 'pglite' ? 'pglite' : 'postgres' });
