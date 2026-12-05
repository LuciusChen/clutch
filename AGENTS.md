# Working on Clutch

- Reproduce a bug through the command a user would run. Extend the existing workflow test when it can demonstrate the failure. Use a disposable database when the result depends on server behavior.
- Fix the rule where its state is owned. Add a fallback only when a supported backend or a reproduced failure needs it. An unknown write outcome must never trigger an automatic retry.
- Record a design decision when a future maintainer would need to know why an alternative was rejected.
