import { describe, it, expect } from 'vitest';
import { normalizeItems } from '../src/inventory.js';

describe('normalizeItems', () => {
  it('merges duplicate SKUs and sorts by SKU (lock ordering)', () => {
    expect(
      normalizeItems([
        { sku: 'MS-002', quantity: 1 },
        { sku: 'KB-001', quantity: 2 },
        { sku: 'MS-002', quantity: 3 },
      ]),
    ).toEqual([
      { sku: 'KB-001', quantity: 2 },
      { sku: 'MS-002', quantity: 4 },
    ]);
  });

  it('rejects non-positive quantities', () => {
    expect(() => normalizeItems([{ sku: 'KB-001', quantity: 0 }])).toThrow();
  });
});
