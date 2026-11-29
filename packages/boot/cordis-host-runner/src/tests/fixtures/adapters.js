return {
  inject: ['commands', 'systemPrompt', 'agentPresets', 'permissionPresets'],
  apply(ctx) {
    ctx.provide('fixtureAdapters', {
      prompt: ctx.systemPrompt.assemble('fixture-model'),
      preset: ctx.agentPresets.effectiveDefaultId(),
      permission: ctx.permissionPresets.defaultPresetName(),
      commandCount: ctx.commands.list().length
    });
  }
};
