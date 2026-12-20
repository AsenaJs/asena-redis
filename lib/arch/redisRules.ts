import type {
  ArchComponent,
  ArchMethod,
  ArchProject,
  ArchRule,
  ComponentSelection,
  MethodSelection,
} from '@asenajs/asena/arch';
import { getOwnMetadata } from 'reflect-metadata/no-conflict';
import { AsenaRedisService } from '../AsenaRedisService';
import {
  CACHEABLE_METADATA_KEY,
  CACHE_CONFIG_KEY,
  CACHE_EVICT_METADATA_KEY,
  CACHE_PUT_METADATA_KEY,
  REDIS_CACHE_OPTIONS_KEY,
  type CacheCommonOptions,
} from '../cache/CacheOptions';

const METHOD_KEYS = [CACHEABLE_METADATA_KEY, CACHE_PUT_METADATA_KEY, CACHE_EVICT_METADATA_KEY] as const;

const cachedMethods = (app: ArchProject): MethodSelection =>
  app
    .methods()
    .withMetadata(CACHEABLE_METADATA_KEY)
    .or(app.methods().withMetadata(CACHE_PUT_METADATA_KEY))
    .or(app.methods().withMetadata(CACHE_EVICT_METADATA_KEY));

const cachedComponents = (app: ArchProject): ComponentSelection =>
  app
    .components()
    .that('carries a cache decorator', (component) => METHOD_KEYS.some((key) => component.metadata(key) !== undefined));

const redisCacheClasses = (app: ArchProject): ComponentSelection =>
  app
    .components()
    .withMetadata(REDIS_CACHE_OPTIONS_KEY)
    .that('is a post-processor', (component) => component.kind === 'post-processor');

const chainedOptions = (key: symbol, Class: Function): CacheCommonOptions => {
  const chain: Function[] = [];

  for (let link: unknown = Class; typeof link === 'function' && link !== Function.prototype;) {
    chain.unshift(link);
    link = Object.getPrototypeOf(link);
  }

  return Object.assign({}, ...chain.map((link) => (getOwnMetadata(key, link) as CacheCommonOptions | undefined) ?? {}));
};

const methodName = (method: ArchMethod): string => `${method.component.name}.${method.name}`;

const names = (components: readonly ArchComponent[]): string =>
  components
    .map((component) => component.name)
    .sort()
    .join(', ');

/**
 * `@Cacheable` and `@CachePut` do not go on controller route handlers.
 *
 * Why: both store the method's result as JSON. A route handler returns the `Response` built by
 * `context.send()`, which serializes to `{}`, so a cache hit hands the adapter `{}` instead of a
 * response. The cache decorators are documented for service methods: cache the service method the
 * handler calls. `@CacheEvict` stores nothing and is not checked; neither are controller methods
 * that are not routes.
 *
 * Detection: a method carrying `@Cacheable` or `@CachePut` metadata (inherited ones included) that
 * is the handler of a route of its own controller.
 *
 * Opt-in, not part of {@link redisRules}`.recommended`: it applies when handlers answer with
 * `context.send()`. On Ergenecore a handler may return plain data instead, which the adapter turns
 * into a JSON response; such a handler with an explicit `key` caches correctly and is still reported.
 *
 * @example
 * ```typescript
 * import { loadArchProject } from '@asenajs/asena/arch';
 * import { noCachedRouteHandlers } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([noCachedRouteHandlers(app)]);
 * ```
 */
export const noCachedRouteHandlers = (app: ArchProject): ArchRule =>
  app
    .rule(
      'route handlers do not carry @Cacheable or @CachePut',
      app.methods().withMetadata(CACHEABLE_METADATA_KEY).or(app.methods().withMetadata(CACHE_PUT_METADATA_KEY)),
      (method) => {
        const route = app
          .routes()
          .toArray()
          .find(
            (candidate) => candidate.controller.Class === method.component.Class && candidate.handler === method.name,
          );

        if (!route) return null;

        const decorator = method.metadata(CACHEABLE_METADATA_KEY) !== undefined ? '@Cacheable' : '@CachePut';

        return {
          message:
            `${decorator} on ${methodName(method)} caches the result of route ${route.httpMethod} ${route.path}, ` +
            `a Response that does not survive the cache's JSON round trip: a hit returns {} instead of a response. ` +
            `Move the decorator to the service method the handler calls.`,
        };
      },
    )
    .because('the cache stores JSON, and a route handler returns a Response')
    .allowEmpty();

/**
 * No method carries both `@Cacheable` and `@CachePut`.
 *
 * Why: `@Cacheable` skips the method on a hit, `@CachePut` requires it to run on every call. The
 * cache post-processor rejects the pair and fails the boot; this rule reports it without booting,
 * including in an application whose `@RedisCache` class is left out of a test. Inherited decorators
 * count: a `@CachePut` override of a `@Cacheable` base method is the same contradiction.
 *
 * `@CacheEvict` next to either one is not reported: the combination has a documented order
 * (`evict(before) -> read -> method -> write -> evict(after)`), and whether it is useful depends
 * on the `key` functions, which cannot be compared statically.
 *
 * @example
 * ```typescript
 * import { loadArchProject } from '@asenajs/asena/arch';
 * import { noCacheableWithCachePut } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([noCacheableWithCachePut(app)]);
 * ```
 */
export const noCacheableWithCachePut = (app: ArchProject): ArchRule =>
  app
    .rule(
      'no method carries both @Cacheable and @CachePut',
      app.methods().withMetadata(CACHEABLE_METADATA_KEY),
      (method) =>
        method.metadata(CACHE_PUT_METADATA_KEY) === undefined
          ? null
          : {
              message:
                `${methodName(method)} carries both @Cacheable and @CachePut: @Cacheable skips the method on a hit, ` +
                `@CachePut requires it to run every time, and the cache fails the boot. Keep one of them.`,
            },
    )
    .because('@Cacheable and @CachePut contradict each other and the cache rejects the pair at boot')
    .allowEmpty();

/**
 * An application that uses cache decorators declares a `@RedisCache` class.
 *
 * Why: `CachePostProcessor` carries no `@PostProcessor` and `node_modules` is never scanned, so
 * caching only runs when a `@RedisCache` subclass lives in the source folder. Without one the
 * decorators record metadata nothing reads: every call runs the method, with no error and no
 * warning. A `@RedisCache` class registered by the entry file belongs in `include`.
 *
 * Detection: every component carrying `@Cacheable`, `@CachePut` or `@CacheEvict` metadata is
 * reported when no post-processor carries `@RedisCache` metadata.
 *
 * @example
 * ```typescript
 * import { loadArchProject } from '@asenajs/asena/arch';
 * import { redisCacheDeclared } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([redisCacheDeclared(app)]);
 * ```
 */
export const redisCacheDeclared = (app: ArchProject): ArchRule =>
  app
    .rule('cache decorators have a @RedisCache class to run them', cachedComponents(app), (component) =>
      redisCacheClasses(app).toArray().length > 0
        ? null
        : {
            message:
              `${component.name} carries cache decorators, but the application has no @RedisCache class, so nothing ` +
              `reads them and every call runs the method. Declare one in the source folder: ` +
              `@RedisCache() export class AppCache extends CachePostProcessor {}.`,
          },
    )
    .because('without a @RedisCache class the cache decorators silently do nothing')
    .allowEmpty();

/**
 * An application declares at most one `@RedisCache` class.
 *
 * Why: each `@RedisCache` class is a post-processor of its own. Every one of them wraps the cached
 * methods again and writes its own entries, so two classes mean two reads and two writes per call.
 * The documentation's instruction is "Declare one".
 *
 * @example
 * ```typescript
 * import { loadArchProject } from '@asenajs/asena/arch';
 * import { singleRedisCache } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([singleRedisCache(app)]);
 * ```
 */
export const singleRedisCache = (app: ArchProject): ArchRule =>
  app
    .rule('the application declares one @RedisCache class', redisCacheClasses(app), (component) => {
      const all = redisCacheClasses(app).toArray();

      return all.length <= 1
        ? null
        : {
            message:
              `${component.name} is one of ${all.length} @RedisCache classes (${names(all)}). Each wraps the cached ` +
              `methods again and writes its own entries. Keep one @RedisCache class.`,
          };
    })
    .because('every @RedisCache class wraps the cached methods again')
    .allowEmpty();

/**
 * Every cache decorator resolves to exactly one Redis service.
 *
 * Why: the cache picks its `AsenaRedisService` on the first cached call, not at boot, because a
 * post-processor sees the component graph while it is still being built. A wiring mistake
 * therefore passes the boot and rejects calls in production. The `redis` option resolves nearest
 * level first (method decorator, then `@CacheConfig`, then `@RedisCache`) and must then:
 * - when set, name a component extending `AsenaRedisService`, by registered name or
 *   `@Implements` key, that no other component answers to: the cache takes the first entry
 *   registered under the name, and registration order is not known statically;
 * - when unset everywhere, find exactly one component extending `AsenaRedisService`.
 *
 * The rule sees the components of the architecture model only: a `@Redis` service registered by
 * the entry file belongs in `include`. Services swapped in by test `overrides` are not visible.
 *
 * @example
 * ```typescript
 * import { loadArchProject } from '@asenajs/asena/arch';
 * import { cacheServiceResolves } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([cacheServiceResolves(app)]);
 * ```
 */
export const cacheServiceResolves = (app: ArchProject): ArchRule =>
  app
    .rule('cache decorators resolve to one Redis service', cachedMethods(app), (method) => {
      const components = app.components().toArray();
      const services = components.filter((component) => component.Class.prototype instanceof AsenaRedisService);
      const classLevel = chainedOptions(CACHE_CONFIG_KEY, method.component.Class);
      const appLevels = redisCacheClasses(app)
        .toArray()
        .map((component) => chainedOptions(REDIS_CACHE_OPTIONS_KEY, component.Class));
      const messages = new Set<string>();

      for (const key of METHOD_KEYS) {
        const options = method.metadata<CacheCommonOptions>(key);

        if (!options) continue;

        for (const appLevel of appLevels.length > 0 ? appLevels : [{}]) {
          const name = options.redis ?? classLevel.redis ?? appLevel.redis;

          if (name !== undefined) {
            const answering = components.filter(
              (component) => component.name === name || component.interfaces.includes(name),
            );
            const others = answering.filter((component) => !services.includes(component));

            if (answering.length === others.length) {
              messages.add(
                `The cache decorator on ${methodName(method)} names Redis service '${name}', but no component ` +
                  `extending AsenaRedisService is registered under that name, so every cached call rejects. ` +
                  `Point 'redis' at a @Redis service.`,
              );
            } else if (others.length > 0) {
              messages.add(
                `The cache decorator on ${methodName(method)} names Redis service '${name}', but ${names(others)} ` +
                  `also answers to that name and does not extend AsenaRedisService. The container may resolve it ` +
                  `first, and every cached call then rejects. Give the Redis service a name nothing else uses.`,
              );
            } else if (answering.length > 1) {
              messages.add(
                `The cache decorator on ${methodName(method)} names Redis service '${name}', but ${answering.length} ` +
                  `Redis services answer to that name (${names(answering)}), so registration order decides which one ` +
                  `holds the cache. Give the intended Redis service a name nothing else uses.`,
              );
            }
          } else if (services.length === 0) {
            messages.add(
              `The cache decorator on ${methodName(method)} needs a Redis service, but no component extends ` +
                `AsenaRedisService, so every cached call rejects. Declare a @Redis service.`,
            );
          } else if (services.length > 1) {
            messages.add(
              `The cache decorator on ${methodName(method)} names no Redis service, and ${services.length} are ` +
                `registered (${names(services)}), so every cached call rejects. Set 'redis' on the decorator, ` +
                `on @CacheConfig or on @RedisCache.`,
            );
          }
        }
      }

      return [...messages].map((message) => ({ message }));
    })
    .because('the cache picks its Redis service on the first call, so a wiring mistake passes the boot')
    .allowEmpty();

/**
 * Components with cache decorators stay out of every post-processor's dependency closure.
 *
 * Why: post-processors and everything they inject are created before post-processing starts, so
 * the cache never wraps them and their cache decorators silently do nothing. The documentation
 * says to keep cached services out of what post-processors inject.
 *
 * Detection: the closure the IoC engine builds, followed from every post-processor through
 * `@Inject` fields that name a registered component and through `@Strategy` fields. Prototype-scoped
 * components are not reported, because each later resolution creates a new, wrapped instance.
 *
 * @example
 * ```typescript
 * import { loadArchProject } from '@asenajs/asena/arch';
 * import { cachedComponentsOutsidePostProcessors } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([cachedComponentsOutsidePostProcessors(app)]);
 * ```
 */
export const cachedComponentsOutsidePostProcessors = (app: ArchProject): ArchRule =>
  app
    .rule('post-processors do not depend on components with cache decorators', cachedComponents(app), (component) => {
      if (component.scope !== 'singleton') return null;

      const pulledInBy = new Map<ArchComponent, ArchComponent>();

      for (const postProcessor of app.components().toArray()) {
        if (postProcessor.kind !== 'post-processor') continue;

        const queue: ArchComponent[] = [postProcessor];

        for (let current = queue.shift(); current; current = queue.shift()) {
          if (pulledInBy.has(current)) continue;

          pulledInBy.set(current, postProcessor);

          for (const dependency of current.dependencies) {
            if (dependency.kind === 'strategy') {
              queue.push(...dependency.targets);
            } else if (dependency.kind === 'inject') {
              queue.push(...dependency.targets.filter((target) => target.name === dependency.targetName));
            }
          }
        }
      }

      const postProcessor = pulledInBy.get(component);

      if (!postProcessor) return null;

      return {
        message:
          postProcessor === component
            ? `${component.name} is a post-processor, and post-processors are never post-processed, so its cache ` +
              `decorators do nothing. Move the cached methods to a service.`
            : `${component.name} is in the dependency closure of post-processor ${postProcessor.name}, so it is ` +
              `created before post-processing starts and its cache decorators do nothing. Stop injecting it, ` +
              `directly or through another component, into ${postProcessor.name}.`,
      };
    })
    .because('a component created before post-processing starts is never wrapped by the cache')
    .allowEmpty();

/**
 * Architecture rules for `@asenajs/asena-redis` caching. Needs `@asenajs/asena` >= 0.13.2.
 *
 * Every rule passes an application that does not use the cache.
 *
 * @example
 * ```typescript
 * import { loadArchProject, presets } from '@asenajs/asena/arch';
 * import { redisRules } from '@asenajs/asena-redis/arch';
 *
 * const app = await loadArchProject();
 * app.verify([...presets.recommended(app), ...redisRules.recommended(app)]);
 * ```
 */
export const redisRules = {
  /**
   * {@link noCacheableWithCachePut}, {@link redisCacheDeclared}, {@link singleRedisCache},
   * {@link cacheServiceResolves} and {@link cachedComponentsOutsidePostProcessors}.
   * {@link noCachedRouteHandlers} is opt-in: add it when route handlers answer with `context.send()`.
   *
   * @param app - Loaded architecture project
   * @returns The recommended Redis rules
   */
  recommended: (app: ArchProject): ArchRule[] => [
    noCacheableWithCachePut(app),
    redisCacheDeclared(app),
    singleRedisCache(app),
    cacheServiceResolves(app),
    cachedComponentsOutsidePostProcessors(app),
  ],
};
