return {
  inject: ['tools'],
  apply(ctx) {
    let disposeEffect;
    disposeEffect = ctx.effect(() => () => ctx.provide('fixtureCleaned', { ok: true }));
    ctx.provide('fixtureService', { value: 1 });
    ctx.tools.register({ name: 'dynamic_echo', description: 'Echo', parameters: { type: 'object' } }, async (args) => 'echo:' + args.value);
    harness.handle('ping', () => ({ pong: true }));
    harness.handle('cleanup', () => { disposeEffect(); return true; });
  }
};