/**
 * Architecture rules for `@asenajs/asena-redis`, used with `@asenajs/asena/arch`
 * (`@asenajs/asena` >= 0.13.2).
 *
 * @module
 */
export {
  redisRules,
  noCachedRouteHandlers,
  noCacheableWithCachePut,
  redisCacheDeclared,
  singleRedisCache,
  cacheServiceResolves,
  cachedComponentsOutsidePostProcessors,
} from './redisRules';
