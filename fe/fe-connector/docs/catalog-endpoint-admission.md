# Catalog endpoint admission foundation

`ConnectorProvider.securitySurface(properties)` resolves the endpoint declarations
for a detached candidate configuration. It must not create a connector, load a
driver, open files, resolve DNS, or contact an external service. The default
implementation delegates to the existing static `securitySurface()` method.
Static driver and secret declarations remain available at provider registration.

The configuration-aware surface supports:

- `withSsrfEndpointValues(key, values...)`: replace one property's raw value with
  its effective destinations. An empty list marks a saved option as dormant;
  multiple values describe derived destinations. A projection can supply a target
  even if the corresponding raw property is absent. Each projected entry is one
  destination and is never split using the raw property's comma-list syntax.
- `withCommaSeparatedSsrfEndpoints(keys...)`: explicitly identify endpoint lists.
  A comma in a single HTTP URL's path or query is otherwise preserved.
- Existing default-port, JDBC driver, MySQL URL and secret declarations. Every
  builder preserves the other declarations, and projections snapshot their inputs.

Providers must follow their actual client selection and alias precedence when
constructing these declarations. A dormant metadata option does not imply that
another client cannot consume the same raw property. Storage projections belong
to the filesystem layer and are outside this utility's current scope.

`CatalogEndpointSecurity.validate` is a standalone engine utility. Its caller
supplies the resolved surface and the same detached properties. It checks all
active destinations rather than deciding whether a particular ALTER key matters;
a metastore switch can activate a previously saved destination. Callers remain
responsible for admission order, publication, persistence and concurrent updates.

With the installed `SecurityChecker` enabled, the utility:

1. Resolves the provider's effective values and explicit list syntax.
2. Parses HTTP(S), explicit-port network URIs, and host/port authorities. A
   declared client default port applies only to scheme-less authorities.
3. Rejects placeholders and unparseable active destinations without echoing URL
   values or parser causes, which may contain credentials.
4. Deduplicates host/port pairs within the call, ignoring DNS-name and address-hex
   case while preserving IPv6 scope identifier case, then delegates each destination
   to the existing policy. Parsing itself performs no network operations; the
   enabled policy uses its existing point-in-time connection probe.

An absent or blank optional value contributes no target. When the checker is
absent or disabled, validation returns before parsing and issues no probe. The
utility does not define an IP allowlist or change the checker's existing rules.

This change supplies the foundation only. Existing CREATE/ALTER routing continues
to use its existing gate; it is not switched to this utility here. Catalog-specific
configuration declarations, shared storage parsing, and runtime SDK hooks are
separate integration changes. Admission alone does not protect later requests,
DNS changes, redirects, discovery or asynchronous token refresh.

The SPI additions advance the connector plugin API from 43.0 to 44.0. Rebuild
connector plugins against the new API before deploying them with this FE; the
existing API version gate enforces the version match. No new SQL syntax,
persisted catalog format, configuration or session variable is introduced.
