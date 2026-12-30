// Whoever holds a token of the `test` issuer calls every method: the sat's calls are those a revocation ends.
local keySet(secret) =
  local base64url = std.strReplace(std.strReplace(std.rstripChars(std.base64(secret), '='), '+', '-'), '/', '_');
  std.manifestJsonMinified({ keys: [{ kty: 'oct', alg: 'HS256', k: base64url }] });
local service = '/malonaz.authentication.revocation.revocation_service.v1.RevocationService/';

{
  issuers: [{
    id: 'test',
    issuer: 'test',
    audience: 'test',
    jwks: keySet(std.native('env')('SAT_ISSUER_SECRET')),
    grants_cel: '[Grant{role: "caller", scope: "*"}]',
  }],
  // The interceptor reads the revocations as the service serving them.
  service_accounts: [{ id: 'revocation-service', grants: [{ role: 'reader', scope: '*' }] }],
  roles: [
    { id: 'caller', rules: [{ methods: [service + '*'] }] },
    { id: 'reader', rules: [{ methods: [service + 'ListRevocations'] }] },
  ],
}
