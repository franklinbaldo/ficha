import { beforeEach, describe, expect, it, vi } from 'vitest';
import { attachCnpjs, attachRaizes, attachSocios, createDuckDB } from './analytical';
import { currentSnapshot, fetchManifest } from './manifest';
import { createOkfLab } from './okf-lab';

vi.mock('./analytical', () => ({
  attachCnpjs: vi.fn(),
  attachRaizes: vi.fn(),
  attachSocios: vi.fn(),
  createDuckDB: vi.fn(),
}));
vi.mock('./manifest', () => ({
  currentSnapshot: vi.fn(),
  fetchManifest: vi.fn(),
}));

const manifest = {} as NonNullable<Awaited<ReturnType<typeof fetchManifest>>>;
const snapshot = {
  date: '2026-11',
  files: {
    cnpjs: { url: 'cnpjs.parquet' },
    raizes: { url: 'raizes.parquet' },
    socios: { url: 'socios.parquet' },
  },
} as NonNullable<ReturnType<typeof currentSnapshot>>;
const terminate = vi.fn<() => Promise<void>>();
const db = { terminate } as unknown as Awaited<ReturnType<typeof createDuckDB>>;
const attachments = [attachCnpjs, attachRaizes, attachSocios] as const;

beforeEach(() => {
  vi.resetAllMocks();
  vi.mocked(fetchManifest).mockResolvedValue(manifest);
  vi.mocked(currentSnapshot).mockReturnValue(snapshot);
  vi.mocked(createDuckDB).mockResolvedValue(db);
  terminate.mockResolvedValue(undefined);
  for (const attach of attachments) vi.mocked(attach).mockResolvedValue(undefined);
});

describe('OKF lab engine ownership', () => {
  it('returns the live engine and attaches all relations from the same snapshot', async () => {
    await expect(createOkfLab()).resolves.toEqual({ db, snapshotDate: snapshot.date });
    expect(attachCnpjs).toHaveBeenCalledExactlyOnceWith(db, 'cnpjs.parquet');
    expect(attachRaizes).toHaveBeenCalledExactlyOnceWith(db, 'raizes.parquet');
    expect(attachSocios).toHaveBeenCalledExactlyOnceWith(db, 'socios.parquet');
    expect(terminate).not.toHaveBeenCalled();
  });

  it.each([0, 1, 2] as const)('terminates once when attachment %i fails', async (index) => {
    const cause = new Error('attachment failed');
    const failingAttachment = attachments[index];
    vi.mocked(failingAttachment).mockRejectedValueOnce(cause);
    await expect(createOkfLab()).rejects.toBe(cause);
    expect(terminate).toHaveBeenCalledTimes(1);
    for (const [i, attach] of attachments.entries()) {
      expect(attach).toHaveBeenCalledTimes(i <= index ? 1 : 0);
    }
  });

  it('preserves the original attachment error if termination fails', async () => {
    const cause = new Error('attachment failed');
    vi.mocked(attachSocios).mockRejectedValueOnce(cause);
    terminate.mockRejectedValueOnce(new Error('termination failed'));
    await expect(createOkfLab()).rejects.toBe(cause);
    expect(terminate).toHaveBeenCalledTimes(1);
  });

  it('does not allocate an engine when the manifest is missing', async () => {
    vi.mocked(fetchManifest).mockResolvedValueOnce(null);
    await expect(createOkfLab()).rejects.toThrow('Dados ainda não publicados');
    expect(createDuckDB).not.toHaveBeenCalled();
    expect(terminate).not.toHaveBeenCalled();
  });

  it('does not allocate an engine when the current snapshot is missing', async () => {
    vi.mocked(currentSnapshot).mockReturnValueOnce(null);
    await expect(createOkfLab()).rejects.toThrow('Manifesto sem snapshot corrente válido');
    expect(createDuckDB).not.toHaveBeenCalled();
    expect(terminate).not.toHaveBeenCalled();
  });

  it('does not attempt to terminate an engine it never received', async () => {
    const cause = new Error('engine creation failed');
    vi.mocked(createDuckDB).mockRejectedValueOnce(cause);
    await expect(createOkfLab()).rejects.toBe(cause);
    expect(terminate).not.toHaveBeenCalled();
    for (const attach of attachments) expect(attach).not.toHaveBeenCalled();
  });
});
