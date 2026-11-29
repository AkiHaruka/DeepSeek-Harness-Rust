// Read-only data-service view plus the undefined contract for absent services.
return {
  inject: ['demoData'],
  apply(ctx) {
    const missing = ctx.get('absentService');
    const view = ctx.get('demoData');
    let rejected = '';
    try { view.rename('a'); } catch (error) { rejected = String(error && error.message); }
    ctx.provide('fixtureDataView', {
      missingIsUndefined: missing === undefined,
      value: view.value(),
      got: view.get('a'),
      has: view.has('a'),
      keys: view.keys(),
      list: view.list(),
      rejected,
    });
  }
};
