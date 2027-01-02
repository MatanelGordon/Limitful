// README "params": --param, then LIMITFUL_PARAM_<NAME>, then the group's params, then the
// profile's params, then the top-level params.

import { describe, expect, it } from 'vitest';
import { paramsForGroup } from '../../src/config/params.js';
import { resolve } from './helpers.js';

const TEXT = [
  '[params]',
  'crf = "23"',
  'out = "encoded"',
  'top = "top"',
  '[profiles.hq.params]',
  'crf = "18"',
  'prof = "prof"',
  '[rate-controller.groups.video]',
  'match = ["**/*.mov"]',
  'concurrency = 2',
  'params = { crf = "12", out = "video-out", grp = "grp" }',
  '[rate-controller.groups.image]',
  'match = ["**/*.jpg"]',
  'concurrency = 2',
].join('\n');

describe('paramsForGroup', () => {
  it('without a group, merges the profile over the top-level params', () => {
    const { config } = resolve({ project: TEXT, profile: 'hq' });
    expect(paramsForGroup(config, undefined, {})).toEqual({
      crf: '18',
      out: 'encoded',
      top: 'top',
      prof: 'prof',
    });
  });

  it('lets a group override the global params of the same name', () => {
    const { config } = resolve({ project: TEXT, profile: 'hq' });
    expect(paramsForGroup(config, 'video', {})).toEqual({
      crf: '12',
      out: 'video-out',
      top: 'top',
      prof: 'prof',
      grp: 'grp',
    });
  });

  it('leaves a group without params on the global values', () => {
    const { config } = resolve({ project: TEXT, profile: 'hq' });
    expect(paramsForGroup(config, 'image', {})['crf']).toBe('18');
  });

  it('puts LIMITFUL_PARAM_<NAME> above the group', () => {
    const { config } = resolve({
      project: TEXT,
      profile: 'hq',
      env: { LIMITFUL_PARAM_CRF: '30' },
    });
    expect(paramsForGroup(config, 'video', {})['crf']).toBe('30');
    expect(paramsForGroup(config, 'video', {})['out']).toBe('video-out');
  });

  it('puts --param above everything', () => {
    const { config } = resolve({
      project: TEXT,
      profile: 'hq',
      env: { LIMITFUL_PARAM_CRF: '30' },
    });
    expect(paramsForGroup(config, 'video', { crf: '99', extra: 'x' })).toMatchObject({
      crf: '99',
      extra: 'x',
    });
  });

  it('does not change its inputs', () => {
    const { config } = resolve({ project: TEXT });
    const cli = { a: '1' };
    const before = JSON.stringify(config);
    paramsForGroup(config, 'video', cli);
    expect(JSON.stringify(config)).toBe(before);
    expect(cli).toEqual({ a: '1' });
  });

  it('rejects a group that does not exist', () => {
    const { config } = resolve({ project: TEXT });
    expect(() => paramsForGroup(config, 'nope', {})).toThrow(
      /unknown group "nope" \(known: "video", "image"\)/,
    );
  });

  it('rejects a reserved name passed as --param', () => {
    const { config } = resolve({ project: TEXT });
    expect(() => paramsForGroup(config, undefined, { name: 'x' })).toThrow(/"name" is reserved/);
    expect(() => paramsForGroup(config, undefined, { '3': 'x' })).toThrow(/"3" is reserved/);
  });
});
