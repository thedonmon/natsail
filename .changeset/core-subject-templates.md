---
'@natsail/core': minor
---

Add typed subject templates (`defineSubject`, `wildcard`, and `NatsSubjectTemplateError`) to `@natsail/core` for type-safe parameter binding, payload codec pairing, and explicit subscribe-only wildcard matching. Templates must have a literal type, and duplicate parameters, partial-token parameters, and concrete `subject()`/`publish()` calls on literal wildcard templates are compile errors.
