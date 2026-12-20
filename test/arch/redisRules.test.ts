import { describe, expect, it } from 'bun:test';
import { loadArchProject, type ArchProject, type ArchRule } from '@asenajs/asena/arch';
import { Controller, PostProcessor, Service } from '@asenajs/asena/decorators';
import { Get } from '@asenajs/asena/decorators/http';
import { Implements, Inject, Scope, Strategy } from '@asenajs/asena/decorators/ioc';
import type { ComponentPostProcessor } from '@asenajs/asena/ioc/types';
import { AsenaRedisService } from '../../lib/AsenaRedisService';
import { CachePostProcessor } from '../../lib/cache/CachePostProcessor';
import { CacheConfig, Cacheable, CacheEvict, CachePut, Redis, RedisCache } from '../../lib/decorators';
import {
  cachedComponentsOutsidePostProcessors,
  cacheServiceResolves,
  noCacheableWithCachePut,
  noCachedRouteHandlers,
  redisCacheDeclared,
  redisRules,
  singleRedisCache,
} from '../../lib/arch';

const config = { url: 'redis://localhost:6379' };

@Redis({ config, name: 'AppRedis' })
class AppRedis extends AsenaRedisService {}

@Redis({ config, name: 'CacheRedis' })
class CacheRedis extends AsenaRedisService {}

@RedisCache({ ttl: 60 })
class AppCache extends CachePostProcessor {}

@Service('UserService')
@CacheConfig({ prefix: 'user' })
class UserService {
  @Cacheable({ key: (id: string) => id })
  public async findById(id: string) {
    return { id };
  }

  @CacheEvict({ key: (id: string) => id })
  public async update(_id: string) {}
}

@Controller('/users')
class UserController {
  @Inject('UserService')
  private users!: UserService;

  @Get('/:id')
  public async get(context: any) {
    return context.send(await this.users.findById(context.getParam('id')));
  }
}

@Service('PlainService')
class PlainService {
  public greet() {
    return 'hello';
  }
}

@Controller('/plain')
class PlainController {
  @Get('/')
  public async get(context: any) {
    return context.send('ok');
  }
}

const NO_CACHE = [PlainService, PlainController];

const violations = async (factory: (app: ArchProject) => ArchRule | ArchRule[], components: Function[]) => {
  const app = await loadArchProject({ components: components as any[] });

  return [factory(app)].flat().flatMap((rule) => rule.check());
};

const summary = async (factory: (app: ArchProject) => ArchRule | ArchRule[], components: Function[]) =>
  (await violations(factory, components)).map((violation) => [violation.subject, violation.message]);

describe('redisRules.recommended', () => {
  it('passes a well-formed cached application, so adopting the pack costs a correct app nothing', async () => {
    expect(await violations(redisRules.recommended, [AppRedis, AppCache, UserService, UserController])).toEqual([]);
  });

  it('passes an application that does not use the cache at all', async () => {
    expect(await violations(redisRules.recommended, NO_CACHE)).toEqual([]);
  });

  it('leaves noCachedRouteHandlers out, because an Ergenecore handler returning plain data caches correctly', async () => {
    @Controller('/plain-data')
    class PlainDataController {
      @Cacheable({ key: () => 'all' })
      @Get('/list')
      public async list() {
        return [{ id: 1 }];
      }
    }

    const components = [AppRedis, AppCache, PlainDataController];

    expect(await violations(redisRules.recommended, components)).toEqual([]);
    expect((await violations(noCachedRouteHandlers, components)).map((v) => v.subject)).toEqual([
      'PlainDataController.list',
    ]);
  });
});

describe('noCachedRouteHandlers', () => {
  @Controller('/bad')
  class CachedRouteController {
    @Cacheable({ key: () => 'all' })
    @Get('/list')
    public async list(context: any) {
      return context.send([]);
    }
  }

  @Controller('/put')
  class PutRouteController {
    @CachePut({ key: () => 'all' })
    @Get('/list')
    public async list(context: any) {
      return context.send([]);
    }
  }

  @Controller('/fine')
  class EvictingController {
    @CacheEvict({ allEntries: true, prefix: 'user' })
    @Get('/flush')
    public async flush(context: any) {
      return context.send({ ok: true });
    }

    @Cacheable({ key: () => 'helper' })
    public async helper() {
      return 1;
    }
  }

  it('reports @Cacheable on a route handler, because a hit would hand the adapter {} instead of a Response', async () => {
    expect(await summary(noCachedRouteHandlers, [CachedRouteController])).toEqual([
      [
        'CachedRouteController.list',
        "@Cacheable on CachedRouteController.list caches the result of route GET /bad/list, a Response that does not survive the cache's JSON round trip: a hit returns {} instead of a response. Move the decorator to the service method the handler calls.",
      ],
    ]);
  });

  it('reports @CachePut on a route handler for the same reason', async () => {
    const [[subject, message]] = await summary(noCachedRouteHandlers, [PutRouteController]);

    expect(subject).toBe('PutRouteController.list');
    expect(message).toStartWith('@CachePut on PutRouteController.list caches the result of route GET /put/list,');
  });

  it('allows @CacheEvict on a handler and caching on a controller method that is not a route: both work', async () => {
    expect(await violations(noCachedRouteHandlers, [EvictingController])).toEqual([]);
  });

  it('passes an application without cache decorators', async () => {
    expect(await violations(noCachedRouteHandlers, NO_CACHE)).toEqual([]);
  });
});

describe('noCacheableWithCachePut', () => {
  @Service('ContradictoryService')
  class ContradictoryService {
    @Cacheable()
    @CachePut()
    public async load() {
      return 1;
    }
  }

  @Service('BaseReader')
  class BaseReader {
    @Cacheable()
    public async load() {
      return 1;
    }
  }

  @Service('RefreshingReader')
  class RefreshingReader extends BaseReader {
    @CachePut()
    public override async load() {
      return 2;
    }
  }

  @Service('ReadAndEvict')
  class ReadAndEvict {
    @Cacheable({ key: () => 'a' })
    @CacheEvict({ key: () => 'b' })
    public async load() {
      return 1;
    }
  }

  it('reports the pair the cache rejects at boot, without needing a boot', async () => {
    expect(await summary(noCacheableWithCachePut, [ContradictoryService])).toEqual([
      [
        'ContradictoryService.load',
        'ContradictoryService.load carries both @Cacheable and @CachePut: @Cacheable skips the method on a hit, @CachePut requires it to run every time, and the cache fails the boot. Keep one of them.',
      ],
    ]);
  });

  it('reports an override that adds @CachePut to an inherited @Cacheable, as the post-processor merges both', async () => {
    expect((await violations(noCacheableWithCachePut, [RefreshingReader])).map((v) => v.subject)).toEqual([
      'RefreshingReader.load',
    ]);
  });

  it('allows @Cacheable with @CacheEvict, whose order is documented', async () => {
    expect(await violations(noCacheableWithCachePut, [ReadAndEvict, BaseReader])).toEqual([]);
  });

  it('passes an application without cache decorators', async () => {
    expect(await violations(noCacheableWithCachePut, NO_CACHE)).toEqual([]);
  });
});

describe('redisCacheDeclared', () => {
  it('reports cached components when nothing would wrap them, because the decorators then do nothing silently', async () => {
    expect(await summary(redisCacheDeclared, [AppRedis, UserService, UserController])).toEqual([
      [
        'UserService',
        'UserService carries cache decorators, but the application has no @RedisCache class, so nothing reads them and every call runs the method. Declare one in the source folder: @RedisCache() export class AppCache extends CachePostProcessor {}.',
      ],
    ]);
  });

  it('passes once a @RedisCache class is declared', async () => {
    expect(await violations(redisCacheDeclared, [AppRedis, AppCache, UserService])).toEqual([]);
  });

  it('passes an application without cache decorators', async () => {
    expect(await violations(redisCacheDeclared, NO_CACHE)).toEqual([]);
  });
});

describe('singleRedisCache', () => {
  @RedisCache({ ttl: 120 })
  class SecondCache extends CachePostProcessor {}

  it('reports every @RedisCache class when there are two, because each wraps the methods again', async () => {
    expect(await summary(singleRedisCache, [AppCache, SecondCache])).toEqual([
      [
        'AppCache',
        'AppCache is one of 2 @RedisCache classes (AppCache, SecondCache). Each wraps the cached methods again and writes its own entries. Keep one @RedisCache class.',
      ],
      [
        'SecondCache',
        'SecondCache is one of 2 @RedisCache classes (AppCache, SecondCache). Each wraps the cached methods again and writes its own entries. Keep one @RedisCache class.',
      ],
    ]);
  });

  it('passes one @RedisCache class', async () => {
    expect(await violations(singleRedisCache, [AppCache])).toEqual([]);
  });

  it('passes an application without a @RedisCache class', async () => {
    expect(await violations(singleRedisCache, NO_CACHE)).toEqual([]);
  });
});

describe('cacheServiceResolves', () => {
  @Service('MissingNamed')
  class MissingNamed {
    @Cacheable({ redis: 'Missing' })
    public async load() {
      return 1;
    }
  }

  @RedisCache({ redis: 'CacheRedis' })
  class NamingCache extends CachePostProcessor {}

  @RedisCache({ redis: 'Missing' })
  class WrongNamingCache extends CachePostProcessor {}

  @Service('ClassNamed')
  @CacheConfig({ redis: 'AppRedis' })
  class ClassNamed {
    @CacheEvict({ key: () => 'k' })
    public async clear() {}
  }

  @Redis({ config, name: 'InterfaceRedis' })
  @Implements('SharedRedis')
  class InterfaceRedis extends AsenaRedisService {}

  @Service('InterfaceNamed')
  class InterfaceNamed {
    @CachePut({ redis: 'SharedRedis' })
    public async load() {
      return 1;
    }
  }

  it('reports a cache decorator when no Redis service exists, because the first cached call would reject', async () => {
    expect(await summary(cacheServiceResolves, [AppCache, UserService])).toEqual([
      [
        'UserService.findById',
        'The cache decorator on UserService.findById needs a Redis service, but no component extends AsenaRedisService, so every cached call rejects. Declare a @Redis service.',
      ],
      [
        'UserService.update',
        'The cache decorator on UserService.update needs a Redis service, but no component extends AsenaRedisService, so every cached call rejects. Declare a @Redis service.',
      ],
    ]);
  });

  it('reports an unnamed decorator when several Redis services exist, because the cache cannot pick one', async () => {
    const found = await summary(cacheServiceResolves, [AppRedis, CacheRedis, AppCache, UserService]);

    expect(found.map(([subject]) => subject)).toEqual(['UserService.findById', 'UserService.update']);
    expect(found[0]![1]).toBe(
      "The cache decorator on UserService.findById names no Redis service, and 2 are registered (AppRedis, CacheRedis), so every cached call rejects. Set 'redis' on the decorator, on @CacheConfig or on @RedisCache.",
    );
  });

  it('accepts a name set on @RedisCache, the application-wide level', async () => {
    expect(await violations(cacheServiceResolves, [AppRedis, CacheRedis, NamingCache, UserService])).toEqual([]);
  });

  it('reports a name no AsenaRedisService is registered under', async () => {
    expect(await summary(cacheServiceResolves, [AppRedis, AppCache, MissingNamed])).toEqual([
      [
        'MissingNamed.load',
        "The cache decorator on MissingNamed.load names Redis service 'Missing', but no component extending AsenaRedisService is registered under that name, so every cached call rejects. Point 'redis' at a @Redis service.",
      ],
    ]);
  });

  it('resolves @CacheConfig before @RedisCache, nearest level first, as the post-processor does', async () => {
    expect(await violations(cacheServiceResolves, [AppRedis, CacheRedis, WrongNamingCache, ClassNamed])).toEqual([]);
    expect((await violations(cacheServiceResolves, [AppRedis, WrongNamingCache, UserService])).length).toBe(2);
  });

  it('accepts an @Implements key, which the container registers as an alias', async () => {
    expect(await violations(cacheServiceResolves, [InterfaceRedis, AppRedis, AppCache, InterfaceNamed])).toEqual([]);
  });

  it('reports a name only a non-Redis component answers to, because the cache rejects what it resolves', async () => {
    @Service('NotRedis')
    class NotRedis {}

    @Service('PointsAtNotRedis')
    class PointsAtNotRedis {
      @Cacheable({ redis: 'NotRedis' })
      public async load() {
        return 1;
      }
    }

    expect((await violations(cacheServiceResolves, [AppRedis, AppCache, NotRedis, PointsAtNotRedis])).length).toBe(1);
  });

  it('reports a key a non-Redis component shares, because the cache takes whichever entry was registered first', async () => {
    @Service('SharedCounter')
    @Implements('SharedRedis')
    class SharedCounter {}

    expect(await summary(cacheServiceResolves, [InterfaceRedis, SharedCounter, AppCache, InterfaceNamed])).toEqual([
      [
        'InterfaceNamed.load',
        "The cache decorator on InterfaceNamed.load names Redis service 'SharedRedis', but SharedCounter also answers to that name and does not extend AsenaRedisService. The container may resolve it first, and every cached call then rejects. Give the Redis service a name nothing else uses.",
      ],
    ]);
  });

  it('reports a key shared by two Redis services, because registration order decides which one holds the cache', async () => {
    @Redis({ config, name: 'OtherInterfaceRedis' })
    @Implements('SharedRedis')
    class OtherInterfaceRedis extends AsenaRedisService {}

    expect(
      await summary(cacheServiceResolves, [InterfaceRedis, OtherInterfaceRedis, AppCache, InterfaceNamed]),
    ).toEqual([
      [
        'InterfaceNamed.load',
        "The cache decorator on InterfaceNamed.load names Redis service 'SharedRedis', but 2 Redis services answer to that name (InterfaceRedis, OtherInterfaceRedis), so registration order decides which one holds the cache. Give the intended Redis service a name nothing else uses.",
      ],
    ]);
  });

  it('passes an application without cache decorators', async () => {
    expect(await violations(cacheServiceResolves, NO_CACHE)).toEqual([]);
  });
});

describe('cachedComponentsOutsidePostProcessors', () => {
  @PostProcessor()
  class TracingPostProcessor implements ComponentPostProcessor {
    @Inject('UserService')
    public users!: UserService;

    public postProcess<T>(instance: T): T {
      return instance;
    }
  }

  @Service('AuditLog')
  class AuditLog {
    @Inject('UserService')
    public users!: UserService;
  }

  @PostProcessor()
  class AuditingPostProcessor implements ComponentPostProcessor {
    @Inject('AuditLog')
    public audit!: AuditLog;

    public postProcess<T>(instance: T): T {
      return instance;
    }
  }

  @Service('CachedReader')
  @Implements('Reader')
  class CachedReader {
    @Cacheable()
    public async read() {
      return 1;
    }
  }

  @PostProcessor()
  class StrategyPostProcessor implements ComponentPostProcessor {
    @Strategy('Reader')
    public readers!: CachedReader[];

    public postProcess<T>(instance: T): T {
      return instance;
    }
  }

  @RedisCache()
  class SelfCachingCache extends CachePostProcessor {
    @Cacheable()
    public async lookup() {
      return 1;
    }
  }

  @Service({ name: 'PerCallService', scope: Scope.PROTOTYPE })
  class PerCallService {
    @Cacheable()
    public async load() {
      return 1;
    }
  }

  @PostProcessor()
  class PerCallPostProcessor implements ComponentPostProcessor {
    @Inject('PerCallService')
    public perCall!: PerCallService;

    public postProcess<T>(instance: T): T {
      return instance;
    }
  }

  it('reports a cached service a post-processor injects, because it is created before caching starts', async () => {
    expect(
      await summary(cachedComponentsOutsidePostProcessors, [AppRedis, AppCache, UserService, TracingPostProcessor]),
    ).toEqual([
      [
        'UserService',
        'UserService is in the dependency closure of post-processor TracingPostProcessor, so it is created before post-processing starts and its cache decorators do nothing. Stop injecting it, directly or through another component, into TracingPostProcessor.',
      ],
    ]);
  });

  it('follows the closure transitively, as the IoC engine does', async () => {
    expect(
      (
        await violations(cachedComponentsOutsidePostProcessors, [
          AppCache,
          UserService,
          AuditLog,
          AuditingPostProcessor,
        ])
      ).map((v) => v.subject),
    ).toEqual(['UserService']);
  });

  it('follows @Strategy fields to every implementation, as the IoC engine does', async () => {
    expect(
      (await violations(cachedComponentsOutsidePostProcessors, [AppCache, CachedReader, StrategyPostProcessor])).map(
        (v) => v.subject,
      ),
    ).toEqual(['CachedReader']);
  });

  it('reports cache decorators on a post-processor itself, since post-processors are never post-processed', async () => {
    expect(await summary(cachedComponentsOutsidePostProcessors, [SelfCachingCache])).toEqual([
      [
        'SelfCachingCache',
        'SelfCachingCache is a post-processor, and post-processors are never post-processed, so its cache decorators do nothing. Move the cached methods to a service.',
      ],
    ]);
  });

  it('allows a prototype-scoped cached service, whose later instances are wrapped', async () => {
    expect(
      await violations(cachedComponentsOutsidePostProcessors, [AppCache, PerCallService, PerCallPostProcessor]),
    ).toEqual([]);
  });

  it('passes a cached service nothing in a post-processor closure injects', async () => {
    expect(
      await violations(cachedComponentsOutsidePostProcessors, [AppRedis, AppCache, UserService, UserController]),
    ).toEqual([]);
  });

  it('passes an application without cache decorators', async () => {
    expect(await violations(cachedComponentsOutsidePostProcessors, NO_CACHE)).toEqual([]);
  });
});
