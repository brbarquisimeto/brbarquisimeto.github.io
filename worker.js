const CONFIG = {
  BLOG_URL: "https://www.bienesraicesbarquisimeto.com.ve",
  SOURCE_BASE: "https://www.rivinotinto.com/bienesraicesbarquisimeto/",
  CACHE_VERSION: "v14-fast-edge-catalog",
  CACHE_TTL_SECONDS: 3600,     // 60 minutos de caché maestra en el borde de Cloudflare
  STALE_TTL_SECONDS: 86400,    // Hasta 24h de respaldo stale mientras revalida en segundo plano
  LIST_CACHE_TTL: 300,         // 5 minutos de caché HTTP en navegador/CDN para listados
  DETAIL_CACHE_TTL: 3600,      // 60 minutos para fichas individuales
  MAX_PAGINATION_PAGES: 25,    // Máximo de páginas de resultados.php a recorrer
  MAX_FETCH_CALLS: 40,         // Tope de seguridad de peticiones salientes por invocación
  MAX_SUBREQUESTS_BUDGET: 44,  // Presupuesto estricto (< 50 del plan Free de Cloudflare)
  HYDRATION_CONCURRENCY: 6,    // Concurrencia controlada al descargar detalle.php
  CRON_HYDRATE_BATCH_SIZE: 14, // Lote seguro por ejecución del cron (cada 20 min)
  ALLOWED_ORIGINS: [
    "https://www.bienesraicesbarquisimeto.com.ve",
    "https://bienesraicesbarquisimeto.com.ve",
  ],
};

const CRON_LOCK_KEY = `${CONFIG.CACHE_VERSION}:cron-lock:all`;

const DEFAULT_OFFICE = {
  nombre: "Asesor RIV BR Barquisimeto",
  foto: "",
  oficina: "RIV BR Barquisimeto",
  telefono: "+58 412-5255940",
  whatsapp: "584125255940",
};

export default {
  async fetch(request, env, ctx) {
    const corsHeaders = buildCorsHeaders(request);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders });
    }

    if (request.method !== "GET" && request.method !== "HEAD") {
      return jsonResponse(
        {
          ok: false,
          error: true,
          message: "Método no permitido. Use GET o HEAD.",
          cacheVersion: CONFIG.CACHE_VERSION,
          updatedAt: new Date().toISOString(),
        },
        405,
        corsHeaders
      );
    }

    const budget = createSubrequestBudget(CONFIG.MAX_SUBREQUESTS_BUDGET);

    try {
      const url = new URL(request.url);
      const params = url.searchParams;
      const rawDetailId = (params.get("detalle") || params.get("id") || "").replace(/\D/g, "");
      const isDetailRequest = params.has("detalle") || (params.has("id") && Boolean(rawDetailId));
      const forceRefresh = params.get("refresh") === "1" || params.has("t");

      if (isDetailRequest && rawDetailId) {
        const detailPayload = await handlePropertyDetailRequest(
          rawDetailId,
          env,
          ctx,
          budget,
          forceRefresh
        );

        return jsonResponse(detailPayload, 200, {
          ...corsHeaders,
          "Cache-Control": `public, max-age=600, s-maxage=${CONFIG.DETAIL_CACHE_TTL}, stale-while-revalidate=7200`,
          "X-RIV-Cache-Version": CONFIG.CACHE_VERSION,
          "X-RIV-Cache-Status": detailPayload.fromCache ? "HIT" : "MISS",
          "X-RIV-Subrequests": String(budget.used),
        });
      }

      const listPayload = await handleCatalogSearchAndList(
        params,
        env,
        ctx,
        budget,
        forceRefresh
      );

      return jsonResponse(listPayload, 200, {
        ...corsHeaders,
        "Cache-Control": `public, max-age=${CONFIG.LIST_CACHE_TTL}, s-maxage=${CONFIG.LIST_CACHE_TTL}, stale-while-revalidate=3600`,
        "X-RIV-Cache-Version": CONFIG.CACHE_VERSION,
        "X-RIV-Cache-Status": listPayload.fromCache ? "HIT" : "MISS",
        "X-RIV-Subrequests": String(budget.used),
      });
    } catch (err) {
      return jsonResponse(
        {
          ok: false,
          error: true,
          message: err && err.message ? err.message : "Error al consultar el catálogo de origen",
          cacheVersion: CONFIG.CACHE_VERSION,
          subrequestsUsed: budget.used,
          updatedAt: new Date().toISOString(),
        },
        502,
        {
          ...corsHeaders,
          "Cache-Control": "no-store",
          "X-RIV-Cache-Version": CONFIG.CACHE_VERSION,
          "X-RIV-Cache-Status": "ERROR",
          "X-RIV-Subrequests": String(budget.used),
        }
      );
    }
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(handleCronHydration(event, env));
  },
};

/* ============================================================================
- -1. TAREA PROGRAMADA (CRON CADA 20 MIN) E HIDRATACIÓN INCREMENTAL EN KV
- ========================================================================== */

function propertyNeedsHydration(p) {
  if (!p || typeof p !== "object") return false;
  if (!p.detalleCargado) return true;
  if (!p.titulo || /propiedades\s+encontradas/i.test(String(p.titulo))) return true;
  return false;
}

function decorateCatalogMetrics(catalog, subrequestsUsed = 0, forceStale = null) {
  const props = Array.isArray(catalog.properties) ? catalog.properties : [];
  const totalCatalog = props.length;
  const pendingHydration = props.filter((p) => propertyNeedsHydration(p)).length;
  const hydratedCount = Math.max(0, totalCatalog - pendingHydration);
  const ageSec = catalog.updatedAt
    ? (Date.now() - Date.parse(catalog.updatedAt)) / 1000
    : CONFIG.CACHE_TTL_SECONDS + 1;

  const stale =
    typeof forceStale === "boolean"
      ? forceStale
      : pendingHydration > 0 || ageSec > CONFIG.CACHE_TTL_SECONDS;

  return {
    ...catalog,
    ok: true,
    error: false,
    cacheVersion: CONFIG.CACHE_VERSION,
    fromCache: true,
    stale,
    subrequestsUsed,
    totalCatalog,
    hydratedCount,
    pendingHydration,
    total: totalCatalog,
  };
}

async function handleCronHydration(event, env) {
  if (!env || !env.CATALOG_KV) return;

  const budget = createSubrequestBudget(CONFIG.MAX_SUBREQUESTS_BUDGET);

  if (!budget.canConsume(2)) return;
  budget.trackCacheOp();
  const activeLock = await env.CATALOG_KV.get(CRON_LOCK_KEY).catch(() => null);
  if (activeLock) return;

  budget.trackCacheOp();
  await env.CATALOG_KV.put(CRON_LOCK_KEY, new Date().toISOString(), {
    expirationTtl: 300,
  }).catch(() => {});

  try {
    const emptyParams = new URLSearchParams();
    const kvKey = buildKvKey(emptyParams);
    const masterCacheKey = buildMasterCatalogCacheKey(emptyParams);

    if (!budget.canConsume(2)) return;
    budget.trackCacheOp();
    let masterCatalog = await env.CATALOG_KV.get(kvKey, "json").catch(() => null);

    const ageSec =
      masterCatalog && masterCatalog.updatedAt
        ? (Date.now() - Date.parse(masterCatalog.updatedAt)) / 1000
        : Infinity;

    if (
      !masterCatalog ||
      !Array.isArray(masterCatalog.properties) ||
      masterCatalog.properties.length === 0 ||
      ageSec >= CONFIG.CACHE_TTL_SECONDS
    ) {
      const crawl = await fetchAllResultadosPages(emptyParams, budget);
      if (crawl && Array.isArray(crawl.properties) && crawl.properties.length > 0) {
        const oldById = new Map(
          (masterCatalog && Array.isArray(masterCatalog.properties)
            ? masterCatalog.properties
            : []
          ).map((p) => [String(p.propId || p.id), p])
        );

        const mergedProps = crawl.properties.map((fresh) => {
          const prev = oldById.get(String(fresh.propId || fresh.id));
          if (prev && prev.detalleCargado && !propertyNeedsHydration(prev)) {
            return mergeListCardWithDetail(fresh, prev);
          }
          return fresh;
        });

        masterCatalog = {
          updatedAt: new Date().toISOString(),
          source: crawl.firstUrl,
          fuente: crawl.firstUrl,
          pagesFetched: crawl.pagesFetched,
          properties: mergedProps,
        };
      }
    }

    if (!masterCatalog || !Array.isArray(masterCatalog.properties)) return;

    const maxBatch = Math.min(
      CONFIG.CRON_HYDRATE_BATCH_SIZE,
      Math.max(0, budget.remaining() - 2)
    );

    if (maxBatch > 0) {
      const updatedProps = [...masterCatalog.properties];
      const targets = [];

      for (let i = 0; i < updatedProps.length; i++) {
        if (propertyNeedsHydration(updatedProps[i])) {
          targets.push(i);
          if (targets.length >= maxBatch) break;
        }
      }

      let cursor = 0;
      const runWorker = async () => {
        while (cursor < targets.length) {
          if (!budget.canFetch(2)) break;
          const idx = targets[cursor++];
          const current = updatedProps[idx];
          const cleanId = String(current.propId || current.id || "").replace(/\D/g, "");
          if (!cleanId) continue;

          try {
            const detail = await fetchPropertyDetailFull(cleanId, budget);
            if (detail && detail.ok) {
              updatedProps[idx] = mergeListCardWithDetail(current, detail);
            }
          } catch (e) {
            // Conservar registro base si falla una ficha individual
          }
        }
      };

      const workers = [];
      const poolSize = Math.min(CONFIG.HYDRATION_CONCURRENCY, targets.length);
      for (let w = 0; w < poolSize; w++) {
        workers.push(runWorker());
      }
      await Promise.all(workers);

      masterCatalog.properties = updatedProps;
      masterCatalog.updatedAt = new Date().toISOString();
    }

    const decorated = decorateCatalogMetrics(masterCatalog, budget.used);
    if (budget.canConsume(1)) {
      budget.trackCacheOp();
      await persistMasterCatalog(decorated, masterCacheKey, kvKey, caches.default, env);
    }
  } finally {
    await env.CATALOG_KV.delete(CRON_LOCK_KEY).catch(() => {});
  }
}

/* ============================================================================
- 0. PRESUPUESTO DE SUBPETICIONES (MÁX. 44 DE 50 PERMITIDAS EN PLAN FREE)
- ========================================================================== */

function createSubrequestBudget(limit) {
  return {
    limit,
    used: 0,
    fetchCount: 0,
    remaining() {
      return Math.max(0, this.limit - this.used);
    },
    canConsume(count = 1) {
      return this.used + count <= this.limit;
    },
    canFetch(reserveForCache = 2) {
      return (
        this.fetchCount < CONFIG.MAX_FETCH_CALLS &&
        this.used + 1 + reserveForCache <= this.limit
      );
    },
    trackCacheOp() {
      this.used++;
    },
    trackFetchOp() {
      this.used++;
      this.fetchCount++;
    },
  };
}

/* ============================================================================
- 1. ÍNDICE MAESTRO EN CACHE API / KV + SERIALIZACIÓN LIGERA PARA LISTADOS
- ========================================================================== */

function buildMasterCatalogCacheKey(upstreamParams) {
  const sortedEntries = [...upstreamParams.entries()]
    .filter(([, v]) => v !== "")
    .sort(([a], [b]) => a.localeCompare(b));

  const keyUrl = new URL(`https://catalog-cache.internal/${CONFIG.CACHE_VERSION}/master-index.json`);
  for (const [k, v] of sortedEntries) {
    keyUrl.searchParams.append(k, v);
  }
  return new Request(keyUrl.toString(), { method: "GET" });
}

function buildKvKey(upstreamParams) {
  const sortedEntries = [...upstreamParams.entries()]
    .filter(([, v]) => v !== "")
    .sort(([a], [b]) => a.localeCompare(b));
  const suffix = sortedEntries.map(([k, v]) => `${k}=${v}`).join("&") || "all";
  return `${CONFIG.CACHE_VERSION}:catalog:${suffix}`;
}

function serializePropertyForList(p, includeFullFields = false) {
  if (includeFullFields) return p;
  return {
    id: p.id,
    propId: p.propId,
    titulo: p.titulo,
    tipo: p.tipo,
    operacion: p.operacion,
    precioTexto: p.precioTexto,
    precio: p.precio,
    precioNum: p.precioNum,
    moneda: p.moneda,
    hab: p.hab,
    banos: p.banos,
    estac: p.estac,
    habitaciones: p.habitaciones,
    estacionamientos: p.estacionamientos,
    m2: p.m2,
    metros: p.metros,
    m2Construccion: p.m2Construccion,
    m2Terreno: p.m2Terreno,
    imagen: p.imagen,
    imagenes: Array.isArray(p.imagenes) ? p.imagenes.slice(0, 2) : p.imagen ? [p.imagen] : [],
    youtubeId: p.youtubeId || null,
    ubicacion: p.ubicacion || "",
    zona: p.zona || "",
    comodidadesTexto: p.comodidadesTexto || "",
    agenteNombre: p.agenteNombre || "",
    enlace: p.enlace,
    detalleCargado: Boolean(p.detalleCargado),
  };
}

async function handleCatalogSearchAndList(params, env, ctx, budget, forceRefresh = false) {
  const onlyFeatured = params.get("destacados") === "1";
  const includeFullFields = params.get("full") === "1";
  const keywordQuery = (params.get("q") || params.get("keyword") || params.get("buscar") || "").trim();
  const locationQuery = (params.get("ubicacion") || params.get("zona") || "").trim();

  const upstreamParams = new URLSearchParams();
  for (const [key, val] of params.entries()) {
    if (
      key === "t" ||
      key === "refresh" ||
      key === "destacados" ||
      key === "full" ||
      key === "compact" ||
      key === "q" ||
      key === "keyword" ||
      key === "buscar" ||
      key === "ubicacion" ||
      key === "zona" ||
      val === ""
    ) {
      continue;
    }
    upstreamParams.append(key, val);
  }

  const cache = caches.default;
  const masterCacheKey = buildMasterCatalogCacheKey(upstreamParams);
  const kvKey = buildKvKey(upstreamParams);
  const rootKvKey = buildKvKey(new URLSearchParams());

  let masterCatalog = null;
  let fromCache = false;
  let isStale = false;

  // 1A) Leer índice maestro en Cache API
  if (!forceRefresh && budget.canConsume(1)) {
    budget.trackCacheOp();
    const cachedRes = await cache.match(masterCacheKey);
    if (cachedRes) {
      masterCatalog = await cachedRes.json().catch(() => null);
      if (masterCatalog && Array.isArray(masterCatalog.properties)) {
        fromCache = true;
        const ageSec = masterCatalog.updatedAt
          ? (Date.now() - Date.parse(masterCatalog.updatedAt)) / 1000
          : 0;
        if (ageSec > CONFIG.CACHE_TTL_SECONDS) {
          isStale = true;
        }
      }
    }
  }

  // 1B) Respaldo en Cloudflare KV: primero clave exacta, luego catálogo general ("all")
  if (!masterCatalog && !forceRefresh && env && env.CATALOG_KV && budget.canConsume(1)) {
    budget.trackCacheOp();
    let kvData = await env.CATALOG_KV.get(kvKey, "json").catch(() => null);

    if (!kvData && kvKey !== rootKvKey && budget.canConsume(1)) {
      budget.trackCacheOp();
      kvData = await env.CATALOG_KV.get(rootKvKey, "json").catch(() => null);
    }

    if (kvData && Array.isArray(kvData.properties)) {
      masterCatalog = kvData;
      fromCache = true;
      const ageSec = masterCatalog.updatedAt
        ? (Date.now() - Date.parse(masterCatalog.updatedAt)) / 1000
        : 0;
      if (ageSec > CONFIG.CACHE_TTL_SECONDS) {
        isStale = true;
      }
      if (ctx && typeof ctx.waitUntil === "function") {
        ctx.waitUntil(
          cache.put(
            masterCacheKey,
            new Response(JSON.stringify(masterCatalog), {
              headers: {
                "Content-Type": "application/json; charset=utf-8",
                "Cache-Control": `public, max-age=${CONFIG.STALE_TTL_SECONDS}, s-maxage=${CONFIG.STALE_TTL_SECONDS}`,
              },
            })
          )
        );
      }
    }
  }

  // 2) Si no existe en caché, descargar resultados.php paginado
  if (!masterCatalog) {
    const crawlResult = await fetchAllResultadosPages(upstreamParams, budget);
    let rawProperties = crawlResult.properties;
    let sourceUrlUsed = crawlResult.firstUrl;

    if (rawProperties.length === 0 && [...upstreamParams.keys()].length === 0 && budget.canFetch(2)) {
      const fallbackUrl = new URL("index.php", CONFIG.SOURCE_BASE).toString();
      const fallbackHtml = await fetchHtml(fallbackUrl, budget);
      rawProperties = parseCardsFromHtml(fallbackHtml);
      sourceUrlUsed = fallbackUrl;
    }

    masterCatalog = {
      updatedAt: new Date().toISOString(),
      source: sourceUrlUsed,
      fuente: sourceUrlUsed,
      pagesFetched: crawlResult.pagesFetched,
      properties: rawProperties,
    };

    saveMasterCatalogAsync(masterCatalog, masterCacheKey, kvKey, cache, env, ctx);
  }

  // 3) Hidratación acotada solo si hay búsqueda textual (q / ubicacion) y queda presupuesto
  const needsDeepTextSearch = Boolean(keywordQuery || locationQuery);
  const unhydratedCountBefore = masterCatalog.properties.filter((p) =>
    propertyNeedsHydration(p)
  ).length;

  if (needsDeepTextSearch && unhydratedCountBefore > 0 && budget.canFetch(2)) {
    const maxToHydrate = Math.min(8, Math.max(0, budget.remaining() - 2));
    if (maxToHydrate > 0) {
      const hydrated = await hydrateCatalogBatchWithinBudget(
        masterCatalog.properties,
        budget,
        maxToHydrate
      );
      if (hydrated.hydratedThisRun > 0) {
        masterCatalog.properties = hydrated.properties;
        masterCatalog.updatedAt = new Date().toISOString();
        saveMasterCatalogAsync(masterCatalog, masterCacheKey, kvKey, cache, env, ctx);
      }
    }
  }

  const pendingHydration = masterCatalog.properties.filter((p) =>
    propertyNeedsHydration(p)
  ).length;
  const hydratedCount = Math.max(0, masterCatalog.properties.length - pendingHydration);
  const effectiveStale = isStale || pendingHydration > 0;

  // 4) Si se solicitaron solo destacados
  let workingProperties = masterCatalog.properties;
  let responseSource = masterCatalog.source;

  if (onlyFeatured) {
    const featUrl = new URL("index.php", CONFIG.SOURCE_BASE).toString();
    responseSource = featUrl;
    if (budget.canFetch(0)) {
      const featHtml = await fetchHtml(featUrl, budget);
      const featCards = parseCardsFromHtml(featHtml);
      const byId = new Map(
        masterCatalog.properties.map((p) => [String(p.propId || p.id), p])
      );
      workingProperties = featCards.map((card) => {
        const cachedFull = byId.get(String(card.propId || card.id));
        return cachedFull || card;
      });
    }
  }

  // 5) Filtrado en memoria (0 subpeticiones)
  let filteredProperties = workingProperties;

  if (locationQuery) {
    const locTokens = normalizeSearchText(locationQuery).split(" ").filter(Boolean);
    filteredProperties = filteredProperties.filter((prop) => {
      const blob = buildPropertySearchBlob(prop);
      return locTokens.every((tok) => blob.includes(tok));
    });
  }

  if (keywordQuery) {
    const normQuery = normalizeSearchText(keywordQuery);
    const queryTokens = normQuery.split(" ").filter(Boolean);

    filteredProperties = filteredProperties.filter((prop) => {
      const codeNorm = normalizeSearchText(prop.propId || prop.id || "");
      if (codeNorm && (codeNorm === normQuery || codeNorm.includes(normQuery))) {
        return true;
      }
      const blob = buildPropertySearchBlob(prop);
      return queryTokens.every((tok) => blob.includes(tok));
    });
  }

  const serializedList = filteredProperties.map((p) =>
    serializePropertyForList(p, includeFullFields)
  );

  return {
    ok: true,
    error: false,
    updatedAt: masterCatalog.updatedAt,
    cacheVersion: CONFIG.CACHE_VERSION,
    fromCache,
    stale: effectiveStale,
    subrequestsUsed: budget.used,
    source: responseSource,
    fuente: responseSource,
    pagesFetched: masterCatalog.pagesFetched,
    totalCatalog: workingProperties.length,
    hydratedCount,
    pendingHydration,
    total: serializedList.length,
    properties: serializedList,
  };
}

function saveMasterCatalogAsync(masterCatalog, masterCacheKey, kvKey, cache, env, ctx) {
  if (
    !masterCatalog ||
    !Array.isArray(masterCatalog.properties) ||
    masterCatalog.properties.length === 0
  ) {
    return;
  }
  const decorated = decorateCatalogMetrics(masterCatalog);
  const promise = persistMasterCatalog(decorated, masterCacheKey, kvKey, cache, env);
  if (ctx && typeof ctx.waitUntil === "function") {
    ctx.waitUntil(promise);
  }
}

async function persistMasterCatalog(masterCatalog, masterCacheKey, kvKey, cache, env) {
  const decorated = decorateCatalogMetrics(masterCatalog);
  const payloadStr = JSON.stringify(decorated);
  const tasks = [
    cache.put(
      masterCacheKey,
      new Response(payloadStr, {
        headers: {
          "Content-Type": "application/json; charset=utf-8",
          "Cache-Control": `public, max-age=${CONFIG.STALE_TTL_SECONDS}, s-maxage=${CONFIG.STALE_TTL_SECONDS}`,
        },
      })
    ),
  ];

  if (env && env.CATALOG_KV) {
    tasks.push(
      env.CATALOG_KV.put(kvKey, payloadStr, {
        expirationTtl: CONFIG.STALE_TTL_SECONDS,
      }).catch(() => {})
    );
  }

  await Promise.all(tasks);
}

async function hydrateCatalogBatchWithinBudget(properties, budget, maxItemsToFetch) {
  const updated = [...properties];
  const pendingIndices = [];

  for (let i = 0; i < updated.length; i++) {
    if (propertyNeedsHydration(updated[i])) {
      pendingIndices.push(i);
      if (pendingIndices.length >= maxItemsToFetch) break;
    }
  }

  if (pendingIndices.length === 0) {
    return { properties: updated, hydratedThisRun: 0 };
  }

  let cursor = 0;
  let hydratedThisRun = 0;

  const worker = async () => {
    while (cursor < pendingIndices.length) {
      if (!budget.canFetch(2)) break;
      const listIdx = pendingIndices[cursor++];
      const item = updated[listIdx];
      const id = String(item.propId || item.id || "").replace(/\D/g, "");
      if (!id) continue;

      try {
        const detail = await fetchPropertyDetailFull(id, budget);
        if (detail && detail.ok) {
          updated[listIdx] = mergeListCardWithDetail(item, detail);
          hydratedThisRun++;
        }
      } catch (e) {
        // Conservar tarjeta base si falla una ficha individual
      }
    }
  };

  const workers = [];
  const count = Math.min(CONFIG.HYDRATION_CONCURRENCY, pendingIndices.length);
  for (let i = 0; i < count; i++) {
    workers.push(worker());
  }
  await Promise.all(workers);

  return { properties: updated, hydratedThisRun };
}

async function handlePropertyDetailRequest(id, env, ctx, budget, forceRefresh = false) {
  const cleanId = String(id || "").replace(/\D/g, "");
  const cache = caches.default;
  const masterCacheKey = buildMasterCatalogCacheKey(new URLSearchParams());
  const detailCacheKey = new Request(
    `https://catalog-cache.internal/${CONFIG.CACHE_VERSION}/detail-${cleanId}.json`,
    { method: "GET" }
  );

  if (!forceRefresh && budget.canConsume(1)) {
    budget.trackCacheOp();
    const cachedDetailRes = await cache.match(detailCacheKey);
    if (cachedDetailRes) {
      const cachedData = await cachedDetailRes.json().catch(() => null);
      if (cachedData && cachedData.ok && !/propiedades\s+encontradas/i.test(String(cachedData.titulo || ""))) {
        return {
          ...cachedData,
          cacheVersion: CONFIG.CACHE_VERSION,
          fromCache: true,
          subrequestsUsed: budget.used,
        };
      }
    }
  }

  if (!forceRefresh && budget.canConsume(1)) {
    budget.trackCacheOp();
    const cachedMasterRes = await cache.match(masterCacheKey);
    if (cachedMasterRes) {
      const masterData = await cachedMasterRes.json().catch(() => null);
      if (masterData && Array.isArray(masterData.properties)) {
        const found = masterData.properties.find(
          (p) => String(p.propId || p.id) === cleanId && !propertyNeedsHydration(p)
        );
        if (found) {
          return {
            ok: true,
            error: false,
            statusOrigen: 200,
            ...found,
            inmueble: found,
            cacheVersion: CONFIG.CACHE_VERSION,
            updatedAt: masterData.updatedAt || new Date().toISOString(),
            fromCache: true,
            subrequestsUsed: budget.used,
          };
        }
      }
    }
  }

  const freshDetail = await fetchPropertyDetailFull(cleanId, budget);
  const payload = {
    ...freshDetail,
    cacheVersion: CONFIG.CACHE_VERSION,
    updatedAt: new Date().toISOString(),
    fromCache: false,
    subrequestsUsed: budget.used,
  };

  if (budget.canConsume(1)) {
    budget.trackCacheOp();
    const toStore = new Response(JSON.stringify(payload), {
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": `public, max-age=${CONFIG.DETAIL_CACHE_TTL}, s-maxage=${CONFIG.DETAIL_CACHE_TTL}`,
      },
    });
    if (ctx && typeof ctx.waitUntil === "function") {
      ctx.waitUntil(cache.put(detailCacheKey, toStore));
    } else {
      await cache.put(detailCacheKey, toStore);
    }
  }

  return payload;
}

/* ============================================================================
- 2. PAGINACIÓN DE resultados.php (CONTROLADA POR PRESUPUESTO)
- ========================================================================== */

async function fetchAllResultadosPages(upstreamParams, budget) {
  const baseResultsUrl = new URL("resultados.php", CONFIG.SOURCE_BASE);
  for (const [k, v] of upstreamParams.entries()) {
    baseResultsUrl.searchParams.append(k, v);
  }

  const firstUrl = baseResultsUrl.toString();
  const firstHtml = await fetchHtml(firstUrl, budget);
  const byId = new Map();

  const addCards = (html) => {
    const cards = parseCardsFromHtml(html);
    let added = 0;
    for (const item of cards) {
      const key = String(item.propId || item.id);
      if (!byId.has(key)) {
        byId.set(key, item);
        added++;
      }
    }
    return { totalInPage: cards.length, added };
  };

  const firstStats = addCards(firstHtml);
  let pagesFetched = 1;

  const paginationInfo = detectPaginationUrls(firstHtml, baseResultsUrl);

  if (paginationInfo.urls.length > 0) {
    const batchSize = 8;
    for (let i = 0; i < paginationInfo.urls.length; i += batchSize) {
      if (!budget.canFetch(2)) break;
      const batch = paginationInfo.urls
        .slice(i, i + batchSize)
        .slice(0, Math.max(1, budget.remaining() - 2));

      const htmlResults = await Promise.all(
        batch.map((pageUrl) => fetchHtml(pageUrl, budget).catch(() => ""))
      );
      for (const pageHtml of htmlResults) {
        if (!pageHtml) continue;
        pagesFetched++;
        addCards(pageHtml);
      }
    }

    if (paginationInfo.paramName && paginationInfo.maxPage >= 2) {
      let nextPage = paginationInfo.maxPage + 1;
      while (nextPage <= CONFIG.MAX_PAGINATION_PAGES && budget.canFetch(2)) {
        const nextUrl = new URL(baseResultsUrl.toString());
        nextUrl.searchParams.set(paginationInfo.paramName, String(nextPage));
        const nextHtml = await fetchHtml(nextUrl.toString(), budget).catch(() => "");
        if (!nextHtml) break;
        const stats = addCards(nextHtml);
        pagesFetched++;
        if (stats.added === 0) break;
        nextPage++;
      }
    }
  } else if (firstStats.totalInPage >= 6) {
    const candidateParams = ["pagina", "pag", "page"];
    for (const pName of candidateParams) {
      if (!budget.canFetch(2)) break;
      const probeUrl = new URL(baseResultsUrl.toString());
      probeUrl.searchParams.set(pName, "2");
      const probeHtml = await fetchHtml(probeUrl.toString(), budget).catch(() => "");
      if (!probeHtml) continue;
      const stats = addCards(probeHtml);
      if (stats.added > 0) {
        pagesFetched++;
        let nextPage = 3;
        while (nextPage <= CONFIG.MAX_PAGINATION_PAGES && budget.canFetch(2)) {
          const nextUrl = new URL(baseResultsUrl.toString());
          nextUrl.searchParams.set(pName, String(nextPage));
          const nextHtml = await fetchHtml(nextUrl.toString(), budget).catch(() => "");
          if (!nextHtml) break;
          const nextStats = addCards(nextHtml);
          pagesFetched++;
          if (nextStats.added === 0) break;
          nextPage++;
        }
        break;
      }
    }
  }

  return {
    firstUrl,
    pagesFetched,
    properties: Array.from(byId.values()),
  };
}

function detectPaginationUrls(html, baseResultsUrl) {
  const pageUrls = new Map();
  let detectedParam = "";
  let maxPage = 1;

  const hrefRegex =
    /\bhref=["']([^"']*resultados\.php[^"']*|\?[^"']*(?:pagina|pag|page|p)=\d+[^"']*)["']/gi;
  let match;
  while ((match = hrefRegex.exec(html)) !== null) {
    const rawHref = decodeEntities(match[1]);
    try {
      const resolved = new URL(rawHref, baseResultsUrl.toString());
      for (const paramCandidate of ["pagina", "pag", "page", "p"]) {
        const val = resolved.searchParams.get(paramCandidate);
        if (val && /^\d+$/.test(val)) {
          const pageNum = Number(val);
          if (pageNum >= 2 && pageNum <= CONFIG.MAX_PAGINATION_PAGES) {
            detectedParam = paramCandidate;
            if (pageNum > maxPage) maxPage = pageNum;
            const cleanPageUrl = new URL(baseResultsUrl.toString());
            cleanPageUrl.searchParams.set(paramCandidate, String(pageNum));
            pageUrls.set(pageNum, cleanPageUrl.toString());
          }
        }
      }
    } catch (e) {}
  }

  const sortedUrls = [...pageUrls.entries()]
    .sort((a, b) => a[0] - b[0])
    .map((entry) => entry[1]);

  return {
    paramName: detectedParam,
    maxPage,
    urls: sortedUrls,
  };
}

function parseCardsFromHtml(html) {
  const cardBlocks = extractCardBlocks(html);
  const properties = [];
  for (const block of cardBlocks) {
    const parsed = parseListingCard(block.id, block.html);
    if (parsed) {
      properties.push(parsed);
    }
  }
  return properties;
}

function normalizeSearchText(str) {
  return String(str || "")
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

function buildPropertySearchBlob(p) {
  if (!p || typeof p !== "object") return "";
  const parts = [
    p.id,
    p.propId,
    p.codigo,
    p.titulo,
    p.tituloCompleto,
    p.tipo,
    p.operacion,
    p.ubicacion,
    p.zona,
    p.ciudad,
    p.descripcion,
    p.descripcionCompleta,
    Array.isArray(p.comodidades) ? p.comodidades.join(" ") : p.comodidadesTexto || "",
    Array.isArray(p.fichaTecnica) ? p.fichaTecnica.join(" ") : "",
    p.agenteNombre || (p.agente && p.agente.nombre) || "",
  ];
  return normalizeSearchText(parts.filter(Boolean).join(" "));
}

function mergeListCardWithDetail(card, detail) {
  if (!detail || typeof detail !== "object") return card;

  const cleanDetailTitle =
    detail.titulo && !/propiedades\s+encontradas/i.test(String(detail.titulo))
      ? String(detail.titulo).trim()
      : "";
  const cleanCardTitle =
    card.titulo && !/propiedades\s+encontradas/i.test(String(card.titulo))
      ? String(card.titulo).trim()
      : "";

  const resolvedTitle =
    cleanDetailTitle.length >= cleanCardTitle.length
      ? cleanDetailTitle || cleanCardTitle
      : cleanCardTitle || cleanDetailTitle;

  const stillDirty = !resolvedTitle || /propiedades\s+encontradas/i.test(resolvedTitle);

  return {
    ...card,
    titulo: resolvedTitle || card.titulo,
    tituloCompleto: cleanDetailTitle || resolvedTitle || card.titulo,
    tipo: detail.tipo || card.tipo,
    operacion: detail.operacion || card.operacion,
    precioTexto:
      detail.precioTexto && detail.precioTexto !== "Consultar"
        ? detail.precioTexto
        : card.precioTexto,
    precio: detail.precio && detail.precio !== "Consultar" ? detail.precio : card.precio,
    precioNum: detail.precioNum || card.precioNum,
    hab: detail.hab || card.hab,
    habitaciones: detail.habitaciones || card.habitaciones,
    banos: detail.banos || card.banos,
    estac: detail.estac || card.estac,
    estacionamientos: detail.estacionamientos || card.estacionamientos,
    m2: detail.m2 || card.m2,
    metros: detail.metros || card.metros,
    m2Construccion: detail.m2Construccion || card.m2Construccion,
    m2Terreno: detail.m2Terreno || card.m2Terreno,
    imagen: card.imagen || detail.imagen || null,
    imagenes:
      Array.isArray(detail.imagenes) && detail.imagenes.length > 0
        ? detail.imagenes
        : card.imagenes,
    fotos: Array.isArray(detail.fotos) && detail.fotos.length > 0 ? detail.fotos : card.fotos,
    youtubeId: detail.youtubeId || null,
    descripcion: detail.descripcion || "",
    descripcionCompleta: detail.descripcion || "",
    comodidades: Array.isArray(detail.comodidades) ? detail.comodidades : [],
    comodidadesTexto: detail.comodidadesTexto || "",
    fichaTecnica: Array.isArray(detail.fichaTecnica) ? detail.fichaTecnica : [],
    agente: detail.agente || undefined,
    agenteNombre: detail.agenteNombre || "",
    detalleCargado: Boolean(detail.detalleCargado) && !stillDirty,
  };
}

function extractCardBlocks(html) {
  const linkRegex = /detalle\.php\?id=(\d+)/gi;
  const occurrences = new Map();
  let match;

  while ((match = linkRegex.exec(html)) !== null) {
    const id = match[1];
    if (!occurrences.has(id)) {
      occurrences.set(id, { id, firstIdx: match.index, lastIdx: match.index });
    } else {
      occurrences.get(id).lastIdx = match.index;
    }
  }

  const ordered = Array.from(occurrences.values());
  const blocks = [];

  for (let i = 0; i < ordered.length; i++) {
    const curr = ordered[i];
    const prevBound = i > 0 ? ordered[i - 1].lastIdx + 20 : 0;
    const nextBound = i + 1 < ordered.length ? ordered[i + 1].firstIdx : html.length;

    const searchBackStart = Math.max(prevBound, curr.firstIdx - 2400);
    const beforeSlice = html.slice(searchBackStart, curr.firstIdx);
    const openTags = [...beforeSlice.matchAll(/<(?:article|div|li)\b[^>]*>/gi)];

    let cardStart = searchBackStart;
    if (openTags.length > 0) {
      for (let t = openTags.length - 1; t >= 0; t--) {
        const candidatePos = searchBackStart + openTags[t].index;
        const candidateSlice = html.slice(candidatePos, curr.firstIdx);
        const otherIds = [...candidateSlice.matchAll(/detalle\.php\?id=(\d+)/gi)].map((m) => m[1]);
        if (otherIds.some((foundId) => foundId !== curr.id)) {
          break;
        }
        cardStart = candidatePos;
      }
    }

    const maxFwdEnd = Math.min(nextBound, curr.lastIdx + 1000);
    const afterSlice = html.slice(curr.lastIdx, maxFwdEnd);
    const closeMatches = [...afterSlice.matchAll(/<\/(?:article|div|li)>/gi)];

    let cardEnd = maxFwdEnd;
    if (closeMatches.length > 0) {
      const targetClose = closeMatches[Math.min(1, closeMatches.length - 1)];
      cardEnd = curr.lastIdx + targetClose.index + targetClose[0].length;
    }

    const safeEnd = Math.min(cardEnd, nextBound);

    blocks.push({
      id: curr.id,
      html: html.slice(cardStart, safeEnd),
    });
  }

  return blocks;
}

function isValidPropertyTitle(candidate) {
  const text = String(candidate || "").trim();
  if (text.length < 6 || text.length > 140) return false;
  if (/propiedades\s+(?:destacadas|encontradas|similares)/i.test(text)) return false;
  if (/inmuebles\s+similares/i.test(text)) return false;
  if (/^(?:ver\s+(?:detalle|ficha|m[aá]s)|detalles|consultar|contactar|compartir|inicio|propiedades|contacto)$/i.test(text)) {
    return false;
  }
  if (/^(?:descripci[oó]n|comodidades|caracter[ií]sticas|ubicaci[oó]n|informaci[oó]n\s+de\s+contacto|asesor\s+responsable)$/i.test(text)) {
    return false;
  }
  if (/^(?:red\s+inmobiliaria\s+vinotinto|riv\s+(?:bienes\s+ra[ií]ces|br)\s*barquisimeto)$/i.test(text)) {
    return false;
  }
  if (/^(?:US\s*\$|USD|\$|Bs\.?)[\s\d.,]*$/i.test(text)) return false;
  if (/^\d+\s*(?:hab|ba[ñn]os|estac|m2|m²)/i.test(text)) return false;
  return true;
}

function extractCardTitleFromHtml(cardHtml) {
  // 1. Elementos con clase explícita de título (evaluando SOLO los atributos de la etiqueta de apertura)
  const taggedMatches = [
    ...cardHtml.matchAll(/<(h[1-6]|div|p|span|a)\b([^>]*)>([\s\S]*?)<\/\1>/gi),
  ];

  for (const m of taggedMatches) {
    const attrs = m[2] || "";
    if (!/\bclass=["'][^"']*\b(?:property-title|card-title|titulo-propiedad|detalle-titulo|title|titulo|nombre)\b[^"']*["']/i.test(attrs)) {
      continue;
    }
    const candidate = cleanInlineText(m[3]);
    if (isValidPropertyTitle(candidate)) {
      return candidate;
    }
  }

  // 2. Encabezados semánticos <h1>..<h6> dentro de la tarjeta
  for (const hm of cardHtml.matchAll(/<(h[1-6])\b[^>]*>([\s\S]*?)<\/\1>/gi)) {
    const candidate = cleanInlineText(hm[2]);
    if (isValidPropertyTitle(candidate)) {
      return candidate;
    }
  }

  // 3. Enlace directo a detalle.php (texto interno o atributo title) o alt de imagen principal
  for (const am of cardHtml.matchAll(/<a\b([^>]*href=["'][^"']*detalle\.php\?id=\d+[^"']*["'][^>]*)>([\s\S]*?)<\/a>/gi)) {
    const anchorAttrs = am[1] || "";
    const innerCandidate = cleanInlineText(am[2]);
    if (isValidPropertyTitle(innerCandidate)) {
      return innerCandidate;
    }
    const titleAttr = anchorAttrs.match(/\btitle=["']([^"']+)["']/i);
    if (titleAttr) {
      const attrCandidate = cleanInlineText(titleAttr[1]);
      if (isValidPropertyTitle(attrCandidate)) {
        return attrCandidate;
      }
    }
  }

  const imgAlt = cardHtml.match(/<img\b[^>]*\balt=["']([^"']+)["'][^>]*>/i);
  if (imgAlt) {
    const altCandidate = cleanInlineText(imgAlt[1]);
    if (isValidPropertyTitle(altCandidate) && !/agente|asesor|logo/i.test(altCandidate)) {
      return altCandidate;
    }
  }

  return "";
}

function extractDetailTitleFromHtml(html, bodyHtml, pageTitle) {
  // 1. Selector por clase explícita de título de ficha
  for (const m of bodyHtml.matchAll(/<(h[1-4]|div|span)\b([^>]*)>([\s\S]*?)<\/\1>/gi)) {
    const attrs = m[2] || "";
    if (!/\bclass=["'][^"']*\b(?:property-title|titulo-propiedad|detalle-titulo|titulo-inmueble|card-title|title)\b[^"']*["']/i.test(attrs)) {
      continue;
    }
    const candidate = cleanInlineText(m[3]);
    if (isValidPropertyTitle(candidate)) {
      return candidate;
    }
  }

  // 2. Iterar todos los <h1> y <h2> del cuerpo ignorando cabeceras del sitio o secciones
  for (const hm of bodyHtml.matchAll(/<(h[12])\b[^>]*>([\s\S]*?)<\/\1>/gi)) {
    const candidate = cleanInlineText(hm[2]);
    if (isValidPropertyTitle(candidate)) {
      return candidate;
    }
  }

  // 3. Meta og:title o <title> limpiando sufijos de marca
  const ogMatch = html.match(/<meta\b[^>]*property=["']og:title["'][^>]*content=["']([^"']+)["'][^>]*>/i)
    || html.match(/<meta\b[^>]*content=["']([^"']+)["'][^>]*property=["']og:title["'][^>]*>/i);
  const rawMetaTitle = ogMatch ? cleanInlineText(ogMatch[1]) : pageTitle;

  if (rawMetaTitle) {
    const cleanedMeta = rawMetaTitle
      .replace(/\s*[-|–—]\s*(?:RIV|Red Inmobiliaria Vinotinto|Barquisimeto).*$/i, "")
      .trim();
    if (isValidPropertyTitle(cleanedMeta)) {
      return cleanedMeta;
    }
  }

  return "";
}

function sanitizeCardTitle(rawTitle, plainText, tipo) {
  let title = String(rawTitle || "")
    .replace(/\r?\n/g, " ")
    .replace(/^[^\wÁÉÍÓÚÑa-záéíóúñ]*\d+\s+propiedades\s+encontradas.*$/i, "")
    .replace(/^(?:c[oó]d(?:igo)?\.?\s*[:#-]?\s*[a-z0-9-]+\s*[-|–:]\s*)/i, "")
    .replace(/\s+US(?:\s*\$)?[\s\d.,]*$/i, "")
    .replace(/\s+USD[\s\d.,]*$/i, "")
    .replace(/\s+/g, " ")
    .trim();

  if (!title || /\s+en$/i.test(title)) {
    const zoneMatch = plainText.match(
      /(?:Urbanizaci[oó]n\s+[^\n,|]+|Conjunto\s+[^\n,|]+|El Parral|Tri[aá]ngulo del Este|Nueva Segovia|Moyetones[^\n,|]*|Zona Industrial[^\n,|]*|Cabudare|Barquisimeto|Centro(?:-Oeste)?)/i
    );
    const base =
      title && !/\s+en$/i.test(title)
        ? title
        : (title || `${tipo} en`).replace(/\s+en$/i, " en");
    title = `${base} ${zoneMatch ? zoneMatch[0].trim() : "Barquisimeto"}`
      .replace(/\s+/g, " ")
      .trim();
  }

  return title;
}

function parseListingCard(id, cardHtml) {
  const plainText = htmlToText(cardHtml);
  const operacion = detectOperation(plainText);
  const price = extractPriceInfo(plainText);

  let rawTitle = extractCardTitleFromHtml(cardHtml);

  if (!rawTitle) {
    const typePattern =
      /(Apartamento|Casa|Quinta|Townhouse|Consultorio|Edificio|Galp[oó]n|Local|Oficina|Terreno(?:\s*\/\s*Parcela)?|Parcela)\s+en\s+[^\n$|•·]{2,70}/i;
    const fallbackTitleMatch = plainText.match(typePattern);
    if (fallbackTitleMatch) {
      rawTitle = fallbackTitleMatch[0].trim();
    }
  }

  const tipo = detectPropertyType(`${rawTitle} ${plainText}`);
  const titulo = sanitizeCardTitle(rawTitle, plainText, tipo);

  const specs = extractSpecs(plainText);
  const images = extractPropertyImages(cardHtml, CONFIG.SOURCE_BASE);
  const imagen = images.length > 0 ? images[0] : null;

  return {
    id: Number(id) || id,
    propId: String(id),
    titulo,
    tipo,
    operacion,
    precioTexto: price.precioTexto,
    precio: price.precioTexto,
    precioNum: price.precioNum,
    moneda: price.moneda,
    hab: specs.hab,
    banos: specs.banos,
    estac: specs.estac,
    habitaciones: specs.hab,
    estacionamientos: specs.estac,
    m2: specs.m2,
    metros: specs.m2,
    m2Construccion: specs.m2Construccion,
    m2Terreno: specs.m2Terreno,
    imagen,
    imagenes: images,
    fotos: images,
    enlace: `${CONFIG.SOURCE_BASE}detalle.php?id=${id}`,
    detalleCargado: false,
  };
}

/* ============================================================================
- 3. OBTENCIÓN Y PARSEO DE FICHA INDIVIDUAL + COMODIDADES + AGENTE
- ========================================================================== */

async function fetchPropertyDetailFull(id, budget) {
  const detailUrl = `${CONFIG.SOURCE_BASE}detalle.php?id=${encodeURIComponent(id)}`;
  const html = await fetchHtml(detailUrl, budget);

  const titleTagMatch = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
  const pageTitle = titleTagMatch ? cleanInlineText(titleTagMatch[1]) : "";

  const bodyMatch = html.match(/<body[^>]*>([\s\S]*?)<\/body>/i);
  const bodyHtml = bodyMatch ? bodyMatch[1] : html;
  const plainText = htmlToText(bodyHtml);

  const titulo = extractDetailTitleFromHtml(html, bodyHtml, pageTitle);

  const operacion = detectOperation(plainText.slice(0, 1400));
  const price = extractPriceInfo(plainText);
  const tipo = detectPropertyType(`${titulo} ${plainText.slice(0, 900)}`);
  const specs = extractSpecs(plainText);

  const agente = extractAgentFromDetailHtml(bodyHtml, detailUrl);
  const imagenes = extractPropertyImages(bodyHtml, detailUrl, agente.foto);

  const ytMatch = bodyHtml.match(
    /(?:youtube\.com\/(?:embed\/|watch\?v=|shorts\/)|youtu\.be\/)([a-zA-Z0-9_-]{11})/i
  );
  const youtubeId = ytMatch ? ytMatch[1] : null;

  const descripcion = extractCleanDescription(bodyHtml, plainText);
  const comodidades = extractComodidades(bodyHtml);
  const fichaTecnica = extractFichaTecnica(bodyHtml);
  const comodidadesTexto = comodidades.join(", ");
  const comodidadesHtml =
    comodidades.length > 0
      ? `<ul class="riv-comodidades-list">${comodidades
          .map((item) => `<li>${escapeHtml(item)}</li>`)
          .join("")}</ul>`
      : "";

  const resolvedTitle = sanitizeCardTitle(titulo, plainText, tipo);

  const inmuebleObj = {
    id: Number(id) || id,
    propId: String(id),
    titulo: resolvedTitle,
    tipo,
    operacion,
    precioTexto: price.precioTexto,
    precio: price.precioTexto,
    precioNum: price.precioNum,
    moneda: price.moneda,
    hab: specs.hab,
    banos: specs.banos,
    estac: specs.estac,
    habitaciones: specs.hab,
    estacionamientos: specs.estac,
    m2: specs.m2,
    metros: specs.m2,
    m2Construccion: specs.m2Construccion,
    m2Terreno: specs.m2Terreno,
    imagen: imagenes[0] || null,
    imagenes,
    fotos: imagenes,
    youtubeId,
    descripcion,
    comodidades,
    fichaTecnica,
    amenities: comodidades,
    comodidadesTexto,
    comodidadesHtml,
    agente,
    agenteNombre: agente.nombre,
    agenteFoto: agente.foto,
    agenteOficina: agente.oficina,
    agenteTelefono: agente.telefono,
    agenteWhatsapp: agente.whatsapp,
    enlace: detailUrl,
    urlOrigen: detailUrl,
    detalleCargado: true,
  };

  return {
    ok: true,
    error: false,
    statusOrigen: 200,
    ...inmuebleObj,
    inmueble: inmuebleObj,
  };
}

function extractAgentFromDetailHtml(bodyHtml, baseUrl) {
  const contactIdx = bodyHtml.search(
    /Informaci[oó]n de Contacto|Asesor Responsable|Datos del Asesor/i
  );
  if (contactIdx === -1) {
    return { ...DEFAULT_OFFICE };
  }

  const sliceStart = Math.max(0, contactIdx - 250);
  const sliceEnd = Math.min(bodyHtml.length, contactIdx + 2400);
  const contactSlice = bodyHtml.slice(sliceStart, sliceEnd);

  let foto = "";
  const imgMatches = [...contactSlice.matchAll(/<img\b[^>]*>/gi)];
  for (const im of imgMatches) {
    const tag = im[0];
    const srcMatch = tag.match(/\b(?:src|data-src)=["']([^"']+)["']/i);
    if (!srcMatch) continue;
    const resolved = resolveUrl(srcMatch[1], baseUrl);
    if (!resolved || /logo|icon|whatsapp|facebook|instagram|svg/i.test(resolved)) continue;
    foto = resolved;
    break;
  }

  const afterHeadingHtml = contactSlice.slice(Math.max(0, contactIdx - sliceStart));
  const lines = htmlToText(afterHeadingHtml)
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(
      (l) =>
        l.length > 0 &&
        !/^Informaci[oó]n de Contacto$/i.test(l) &&
        !/^Asesor Responsable$/i.test(l) &&
        !/^Foto del agente$/i.test(l) &&
        !/^Contactar por WhatsApp$/i.test(l)
    );

  let nombre = "";
  let oficina = "";
  let telefono = "";

  for (const line of lines) {
    if (/^Oficina\s*:/i.test(line)) {
      oficina = line.replace(/^Oficina\s*:\s*/i, "").trim();
    } else if (/^Tel[eé]fono\s*:|^Celular\s*:|^M[oó]vil\s*:/i.test(line)) {
      telefono = line.replace(/^(?:Tel[eé]fono|Celular|M[oó]vil)\s*:\s*/i, "").trim();
    } else if (
      !nombre &&
      line.length >= 3 &&
      line.length <= 65 &&
      !/^(?:Inicio|Propiedades|Contacto|Pol[ií]tica|Todos los derechos)/i.test(line)
    ) {
      nombre = line;
    }

    if (nombre && oficina && telefono) break;
  }

  let whatsapp = "";
  const waMatch = contactSlice.match(
    /(?:wa\.me\/|api\.whatsapp\.com\/send\/?\?[^"']*phone=)(\d{10,15})/i
  );
  if (waMatch) {
    whatsapp = normalizePhoneToWa(waMatch[1]);
  } else if (telefono) {
    whatsapp = normalizePhoneToWa(telefono);
  }

  return {
    nombre: nombre || DEFAULT_OFFICE.nombre,
    foto: foto || "",
    oficina: oficina || DEFAULT_OFFICE.oficina,
    telefono: telefono || DEFAULT_OFFICE.telefono,
    whatsapp: whatsapp || DEFAULT_OFFICE.whatsapp,
  };
}

function extractBalancedElementHtml(html, openTagRegex) {
  openTagRegex.lastIndex = 0;
  const match = openTagRegex.exec(html);
  if (!match) return "";

  const tagName = match[1].toLowerCase();
  const contentStart = match.index + match[0].length;
  const tagScanner = new RegExp(`<(\\/)?${tagName}\\b[^>]*>`, "gi");
  tagScanner.lastIndex = contentStart;

  let depth = 1;
  let tagMatch;
  while ((tagMatch = tagScanner.exec(html)) !== null) {
    const isClosing = Boolean(tagMatch[1]);
    const isSelfClosing = /\/\s*>$/.test(tagMatch[0]);
    if (isClosing) {
      depth--;
      if (depth === 0) {
        return html.slice(contentStart, tagMatch.index);
      }
    } else if (!isSelfClosing) {
      depth++;
    }
  }

  return html.slice(contentStart);
}

function extractDescriptionByHeading(bodyHtml) {
  const descHeaderRegex =
    /<(h[1-6]|div|span|strong|b|p|label)\b[^>]*>[\s\S]{0,60}?\bDescripci[oó]n(?:\s+del\s+Inmueble|\s+de\s+la\s+Propiedad|\s+General)?\b[\s\S]{0,30}?<\/\1>/gi;

  for (const headerMatch of bodyHtml.matchAll(descHeaderRegex)) {
    const headerText = cleanInlineText(headerMatch[0]);
    if (headerText.length > 45) continue;

    const startIdx = headerMatch.index + headerMatch[0].length;
    let sectionHtml = bodyHtml.slice(startIdx, startIdx + 15000);
    sectionHtml = sectionHtml.replace(/^\s*(?:<\/(?:div|header|span|p|strong|b|h[1-6])>\s*)+/i, "");

    const stopRegex =
      /<(?:h[1-4]\b|div[^>]*class=["'][^"']*(?:card-header|section-title|panel-heading)[^"']*["'][^>]*>)|<(?:h[1-6]|div|strong|b)[^>]*>\s*(?:🛠️\s*|📐\s*|📍\s*|👤\s*|🎥\s*)?(?:Comodidades(?:\s+y\s+Caracter[ií]sticas|\s+del\s+Inmueble)?|Caracter[ií]sticas(?:\s+del\s+Inmueble|\s+Generales)?|Amenidades|Ubicaci[oó]n(?:\s+en\s+el\s+Mapa)?|Localizaci[oó]n|Mapa|Informaci[oó]n\s+de\s+Contacto|Asesor\s+Responsable|Datos\s+del\s+Asesor|Propiedades\s+Similares|Inmuebles\s+Similares|Compartir|Video\s+de\s+la\s+Propiedad)\s*<\/(?:h[1-6]|div|strong|b)>|<footer\b|<iframe\b/i;

    const stopMatch = stopRegex.exec(sectionHtml);
    if (stopMatch) {
      sectionHtml = sectionHtml.slice(0, stopMatch.index);
    }

    const cleaned = htmlToText(sectionHtml).trim();
    if (cleaned.length >= 20) {
      return cleaned;
    }
  }

  return "";
}

function extractCleanDescription(bodyHtml, plainText) {
  const containerRegex =
    /<(div|section|article|p)\b[^>]*(?:class|id)=["'][^"']*\b(?:descripcion|description|detalle-texto|observaciones)(?:[-_](?:inmueble|propiedad|detalle|texto|contenido|body))?\b[^"']*["'][^>]*>/gi;

  let containerMatch;
  while ((containerMatch = containerRegex.exec(bodyHtml)) !== null) {
    const openTag = containerMatch[0];
    if (/(?:titulo|title|header|heading|label)/i.test(openTag)) continue;

    const sliceFromTag = bodyHtml.slice(containerMatch.index);
    const innerHtml = extractBalancedElementHtml(
      sliceFromTag,
      /^<(div|section|article|p)\b[^>]*>/i
    );
    const candidateText = htmlToText(innerHtml)
      .replace(/(?:👤\s*)?Informaci[oó]n de Contacto[\s\S]*$/i, "")
      .trim();

    if (candidateText.length >= 20) {
      return candidateText;
    }
  }

  const byHeading = extractDescriptionByHeading(bodyHtml);
  if (byHeading && byHeading.length >= 20) {
    return byHeading.replace(/(?:👤\s*)?Informaci[oó]n de Contacto[\s\S]*$/i, "").trim();
  }

  const paragraphs = [...bodyHtml.matchAll(/<p\b[^>]*>([\s\S]*?)<\/p>/gi)]
    .map((m) => cleanInlineText(m[1]))
    .filter(
      (p) =>
        p.length >= 15 &&
        !/Informaci[oó]n de Contacto/i.test(p) &&
        !/Todos los derechos reservados/i.test(p) &&
        !/^(?:US\s*\$|USD|\$|Bs\.?)/i.test(p) &&
        !/^(?:Descripci[oó]n|Caracter[ií]sticas|Comodidades)$/i.test(p)
    );
  if (paragraphs.length > 0) {
    return paragraphs.join("\n\n");
  }

  const startIdx = plainText.search(/Descripci[oó]n/i);
  if (startIdx !== -1) {
    return plainText
      .slice(startIdx)
      .replace(/^Descripci[oó]n(?:\s+del\s+Inmueble)?\s*:?\s*/i, "")
      .replace(
        /\n\s*(?:Comodidades|Caracter[ií]sticas(?:\s+del\s+Inmueble|\s+Generales)?|Informaci[oó]n\s+de\s+Contacto|Asesor\s+Responsable|Propiedades\s+Similares)\s*\n[\s\S]*$/i,
        ""
      )
      .trim();
  }

  return "";
}

function extractComodidades(bodyHtml) {
  if (!bodyHtml || typeof bodyHtml !== "string") return [];

  const primaryHeaderRegex =
    /<(h[1-6]|div|span|strong|b|p|label|th)\b[^>]*>[\s\S]{0,80}?\b(?:Comodidades(?:\s+y\s+Caracter[ií]sticas|\s+del\s+Inmueble)?|Amenidades|Equipamiento)\b[\s\S]{0,40}?<\/\1>/gi;

  return extractSectionItemsByHeader(bodyHtml, primaryHeaderRegex);
}

function extractFichaTecnica(bodyHtml) {
  if (!bodyHtml || typeof bodyHtml !== "string") return [];

  const specHeaderRegex =
    /<(h[1-6]|div|span|strong|b|p|label|th)\b[^>]*>[\s\S]{0,80}?\bCaracter[ií]sticas(?:\s+del\s+Inmueble|\s+Generales)?\b[\s\S]{0,40}?<\/\1>/gi;

  return extractSectionItemsByHeader(bodyHtml, specHeaderRegex);
}

function extractSectionItemsByHeader(bodyHtml, headerRegex) {
  const matches = [...bodyHtml.matchAll(headerRegex)];

  for (const headerMatch of matches) {
    const startIdx = headerMatch.index + headerMatch[0].length;
    let sectionHtml = bodyHtml.slice(startIdx, startIdx + 8000);

    sectionHtml = sectionHtml.replace(/^\s*(?:<\/(?:div|header|span|p|strong|b|h[1-6])>\s*)+/i, "");

    const stopRegex =
      /<(?:h[1-4]\b|div[^>]*class=["'][^"']*(?:card-header|section-title|panel-heading)[^"']*["'][^>]*>)|<(?:h[1-6]|div|strong|b)[^>]*>[\s\S]{0,50}?(?:Descripci[oó]n|Ubicaci[oó]n|Localizaci[oó]n|Mapa|Informaci[oó]n\s+de\s+Contacto|Asesor\s+Responsable|Datos\s+del\s+Asesor|Propiedades\s+Similares|Inmuebles\s+Similares|Compartir|Video\s+de\s+la\s+Propiedad)[\s\S]{0,30}?<\/(?:h[1-6]|div|strong|b)>|<footer\b|<iframe\b/i;
    const stopMatch = stopRegex.exec(sectionHtml);
    if (stopMatch) {
      sectionHtml = sectionHtml.slice(0, stopMatch.index);
    }

    const nextBlockMatch = sectionHtml
      .slice(120)
      .search(
        /<(?:h[1-6]|div|strong|b)[^>]*>\s*(?:🛠️\s*|📐\s*)?(?:Comodidades|Caracter[ií]sticas|Amenidades)\b/i
      );
    if (nextBlockMatch !== -1) {
      sectionHtml = sectionHtml.slice(0, 120 + nextBlockMatch);
    }

    const extracted = parseSectionItems(sectionHtml);
    if (extracted.length > 0) {
      return extracted;
    }
  }

  return [];
}

function parseSectionItems(sectionHtml) {
  const itemDivMatches = [
    ...sectionHtml.matchAll(
      /<div\b[^>]*class=["'][^"']*\b(?:caracteristica-item|comodidad-item|amenity-item|feature-item)\b[^"']*["'][^>]*>([\s\S]*?)<\/div>/gi
    ),
  ];
  if (itemDivMatches.length > 0) {
    const cleanedDivs = itemDivMatches.map((m) =>
      m[1].replace(/<strong\b[^>]*>[\s\S]*?<\/strong>/gi, " ")
    );
    const items = cleanItemsList(cleanedDivs);
    if (items.length > 0) return items;
  }

  const liMatches = [...sectionHtml.matchAll(/<li\b[^>]*>([\s\S]*?)<\/li>/gi)].filter(
    (m) => !/<a\b/i.test(m[1])
  );
  if (liMatches.length > 0) {
    const items = cleanItemsList(liMatches.map((m) => m[1]));
    if (items.length > 0) return items;
  }

  const colMatches = [
    ...sectionHtml.matchAll(
      /<(?:div|span)\b[^>]*class=["'][^"']*\b(?:col-(?:xs-|sm-|md-|lg-|xl-)?\d+|badge|comodidad|amenity)\b[^"']*["'][^>]*>([\s\S]*?)<\/(?:div|span)>/gi
    ),
  ].filter((m) => !/<div\b[^>]*class=["'][^"']*\brow\b/i.test(m[1]));
  if (colMatches.length > 0) {
    const items = cleanItemsList(colMatches.map((m) => m[1]));
    if (items.length > 0) return items;
  }

  const normalized = sectionHtml
    .replace(/<(?:br|hr)\s*\/?>/gi, "\n")
    .replace(/<\/(?:li|p|div|span|strong|b|label|td|th|h5|h6)>/gi, "\n")
    .replace(/<[^>]+>/g, " ");

  const lines = decodeEntities(normalized).split(/\r?\n|[✓✔☑•]/);
  const fromLines = cleanItemsList(lines);
  if (fromLines.length > 1) {
    return fromLines;
  }

  if (fromLines.length === 1 && fromLines[0].includes(",")) {
    const commaItems = cleanItemsList(fromLines[0].split(","));
    if (commaItems.length > 1) {
      return commaItems;
    }
  }

  return fromLines;
}

function normalizeAmenityLabel(text) {
  return text
    .replace(/\bpet\s*frendly\b/gi, "Pet Friendly")
    .replace(/\baire\s*acondicionado\b/gi, "Aire Acondicionado")
    .replace(/\bvigilancia\s*privada\b/gi, "Vigilancia Privada")
    .replace(/\s+/g, " ")
    .trim();
}

function isNarrativeOrLabel(text) {
  const s = String(text || "").trim();
  if (!s) return true;

  if (/[:\s]*$/.test(s)) return true;
  if (/^[.,;)\]]/.test(s)) return true;

  const wordCount = s.split(/\s+/).filter(Boolean).length;
  if (wordCount > 6 || s.length > 48) return true;

  if (
    /\b(se define por|para garantizar|el apartamento|la casa|el inmueble|ubicado en|cuenta con|excelente calidad|meticulosamente|instalado en todas|ambiente)\b/i.test(
      s
    )
  ) {
    return true;
  }

  return false;
}

function cleanItemsList(rawItems) {
  const seen = new Set();
  const items = [];

  for (const raw of rawItems) {
    const baseClean = cleanInlineText(raw)
      .replace(/^[\s✓✔☑•·\-–—:*✅❄️🏊‍♂️🚗🛡️🏠📐🛠️]+/, "")
      .replace(/[\s,;|]+$/, "")
      .trim();

    const clean = normalizeAmenityLabel(baseClean);

    if (
      clean.length >= 2 &&
      clean.length <= 48 &&
      !isNarrativeOrLabel(clean) &&
      !/^(comodidades(\s+del\s+inmueble)?|caracter[ií]sticas(\s+del\s+inmueble|\s+generales)?|amenidades|equipamiento|n\/a|no\s+especificado|sin\s+comodidades|ver\s+m[aá]s|ver\s+menos)$/i.test(
        clean
      )
    ) {
      const key = clean.toLowerCase();
      if (!seen.has(key)) {
        seen.add(key);
        items.push(clean);
      }
    }
  }

  return items.slice(0, 30);
}

/* ============================================================================
- 4. UTILIDADES DE PARSEO HTML, CORS, PRECIOS, ESPECIFICACIONES E IMÁGENES
- ========================================================================== */

function buildCorsHeaders(request) {
  const origin = request.headers.get("Origin") || "";
  const isAllowed =
    CONFIG.ALLOWED_ORIGINS.includes(origin) || origin.endsWith(".blogspot.com");

  return {
    "Access-Control-Allow-Origin": isAllowed ? origin : "*",
    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Cache-Control",
    Vary: "Origin",
  };
}

function jsonResponse(data, status = 200, extraHeaders = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      ...extraHeaders,
    },
  });
}

async function fetchHtml(targetUrl, budget) {
  if (budget) {
    if (!budget.canConsume(1)) {
      throw new Error("Presupuesto de subpeticiones alcanzado antes de completar descarga.");
    }
    budget.trackFetchOp();
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 9000);

  try {
    const res = await fetch(targetUrl, {
      signal: controller.signal,
      headers: {
        "User-Agent":
          "Mozilla/5.0 (compatible; RIVBarquisimetoFeed/13.0; +https://www.bienesraicesbarquisimeto.com.ve)",
        Accept: "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "es-VE,es;q=0.9",
      },
    });

    if (!res.ok) {
      throw new Error(`HTTP ${res.status} al consultar ${targetUrl}`);
    }
    return await res.text();
  } finally {
    clearTimeout(timer);
  }
}

function detectOperation(text) {
  if (/\balquiler\b/i.test(text) && !/\bventa\b/i.test(text)) return "Alquiler";
  if (/\bventa\b/i.test(text)) return "Venta";
  if (/\balquiler\b/i.test(text)) return "Alquiler";
  return "Venta";
}

function extractPriceInfo(text) {
  const priceMatch = text.match(/(?:US\s*\$|USD|\$|Bs\.?)\s*[\d.,]+/i);
  if (!priceMatch) {
    return { precioTexto: "Consultar", precioNum: 0, moneda: "USD" };
  }
  const precioTexto = priceMatch[0].replace(/\s+/g, " ").trim();
  const precioNum = parsePriceNumber(precioTexto);
  const moneda = /^Bs/i.test(precioTexto) ? "VES" : "USD";
  return { precioTexto, precioNum, moneda };
}

function extractPropertyImages(htmlFragment, baseUrl, excludeUrl = "") {
  const results = [];
  const seen = new Set();
  const excludeNorm = excludeUrl ? excludeUrl.toLowerCase() : "";

  const pushCandidate = (rawSrc) => {
    const resolved = resolveUrl(rawSrc, baseUrl);
    if (!resolved) return;
    const lower = resolved.toLowerCase();
    if (excludeNorm && lower === excludeNorm) return;
    if (
      lower.endsWith(".svg") ||
      /logo|icon|favicon|avatar|agente|asesor|whatsapp|facebook|instagram|twitter|spinner|loader|placeholder|banner/i.test(
        lower
      )
    ) {
      return;
    }
    if (!seen.has(resolved)) {
      seen.add(resolved);
      results.push(resolved);
    }
  };

  for (const imgMatch of htmlFragment.matchAll(/<img\b[^>]*>/gi)) {
    const tag = imgMatch[0];
    if (/alt=["'][^"']*agente[^"']*["']/i.test(tag)) continue;
    const attrs = [
      ...tag.matchAll(/\b(?:data-src|data-lazy-src|data-original|src)=["']([^"']+)["']/gi),
    ];
    for (const a of attrs) {
      pushCandidate(a[1]);
    }
  }

  for (const hrefMatch of htmlFragment.matchAll(
    /\bhref=["']([^"']+\.(?:jpg|jpeg|png|webp)(?:\?[^"']*)?)["']/gi
  )) {
    pushCandidate(hrefMatch[1]);
  }

  for (const bgMatch of htmlFragment.matchAll(
    /background-image\s*:\s*url\(\s*["']?([^"')]+)["']?\s*\)/gi
  )) {
    pushCandidate(bgMatch[1]);
  }

  return results;
}

function resolveUrl(raw, baseUrl) {
  if (!raw || typeof raw !== "string") return "";
  const trimmed = raw.trim();
  if (!trimmed || trimmed.startsWith("data:")) return "";
  try {
    const full = new URL(trimmed, baseUrl).href;
    return full.replace(/^http:\/\//i, "https://");
  } catch (e) {
    return "";
  }
}

function parseAreaNumber(rawNum) {
  if (!rawNum) return 0;
  const cleaned = String(rawNum).replace(/\./g, "").replace(",", ".");
  return Math.round(parseFloat(cleaned)) || 0;
}

function extractSpecs(text) {
  const habMatch = text.match(/(\d+)\s*(?:Hab(?:itaciones|\.)?|Cuartos?|Dormitorios?)\b/i);
  const banosMatch = text.match(/(\d+)\s*(?:Ba[ñn]os?)\b/i);
  const estacMatch = text.match(/(\d+)\s*(?:Estac(?:ionamientos|\.)?|Puestos?|Garajes?)\b/i);

  const constMatch =
    text.match(/([\d.,]+)\s*(?:m²|m2|mts2?)\s*(?:Construidos?|de\s+Construcci[oó]n)\b/i) ||
    text.match(
      /(?:Construcci[oó]n|[ÁA]rea\s+Construida)\s*:?\s*([\d.,]+)\s*(?:m²|m2|mts2?)?/i
    );
  const terrMatch =
    text.match(/([\d.,]+)\s*(?:m²|m2|mts2?)\s*(?:de\s+)?Terreno\b/i) ||
    text.match(/(?:Terreno|Parcela)\s*:?\s*([\d.,]+)\s*(?:m²|m2|mts2?)?/i);
  const anyM2Match = text.match(/([\d.,]+)\s*(?:m²|m2|mts2?|metros\s*cuadrados)\b/i);

  const m2Construccion = constMatch ? parseAreaNumber(constMatch[1]) : 0;
  const m2Terreno = terrMatch ? parseAreaNumber(terrMatch[1]) : 0;
  const m2 = m2Construccion || m2Terreno || (anyM2Match ? parseAreaNumber(anyM2Match[1]) : 0);

  return {
    hab: habMatch ? Number(habMatch[1]) || 0 : 0,
    banos: banosMatch ? Number(banosMatch[1]) || 0 : 0,
    estac: estacMatch ? Number(estacMatch[1]) || 0 : 0,
    m2,
    m2Construccion,
    m2Terreno,
  };
}

function detectPropertyType(text) {
  if (/\bApartamento\b/i.test(text)) return "Apartamento";
  if (/\b(?:Casa|Quinta|Townhouse)\b/i.test(text)) return "Casa";
  if (/\bConsultorio\b/i.test(text)) return "Consultorio";
  if (/\bEdificio\b/i.test(text)) return "Edificio";
  if (/\bGalp[oó]n\b/i.test(text)) return "Galpón";
  if (/\bLocal\b/i.test(text)) return "Local";
  if (/\bOficina\b/i.test(text)) return "Oficina";
  if (/\b(?:Terreno|Parcela)\b/i.test(text)) return "Terreno / Parcela";
  return "Inmueble";
}

function parsePriceNumber(priceText) {
  const digits = String(priceText || "").replace(/[^\d.,]/g, "");
  if (!digits) return 0;
  const normalized = digits.replace(/\./g, "").replace(",", ".");
  return Number(normalized) || 0;
}

function normalizePhoneToWa(phoneStr) {
  const digits = String(phoneStr || "").replace(/\D/g, "");
  if (!digits) return "";
  if (digits.startsWith("58")) return digits;
  if (digits.startsWith("0") && digits.length === 11) return "58" + digits.slice(1);
  if (digits.length === 10) return "58" + digits;
  return digits;
}

function escapeHtml(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function cleanInlineText(htmlStr) {
  return decodeEntities(String(htmlStr || "").replace(/<[^>]+>/g, " "))
    .replace(/\s+/g, " ")
    .trim();
}

function htmlToText(htmlStr) {
  const withBreaks = String(htmlStr || "")
    .replace(/<script\b[\s\S]*?<\/script>/gi, "")
    .replace(/<style\b[\s\S]*?<\/style>/gi, "")
    .replace(/<li\b[^>]*>/gi, "\n• ")
    .replace(/<(?:br|\/?p|\/?div|\/?li|\/?h[1-6]|\/?tr)\b[^>]*>/gi, "\n")
    .replace(/<[^>]+>/g, " ");

  return decodeEntities(withBreaks)
    .split("\n")
    .map((line) => line.replace(/[ \t]+/g, " ").trim())
    .filter(Boolean)
    .join("\n");
}

function decodeEntities(str) {
  const named = {
    "&amp;": "&",
    "&lt;": "<",
    "&gt;": ">",
    "&quot;": '"',
    "&#39;": "'",
    "&apos;": "'",
    "&nbsp;": " ",
    "&aacute;": "á",
    "&eacute;": "é",
    "&iacute;": "í",
    "&oacute;": "ó",
    "&uacute;": "ú",
    "&Aacute;": "Á",
    "&Eacute;": "É",
    "&Iacute;": "Í",
    "&Oacute;": "Ó",
    "&Uacute;": "Ú",
    "&ntilde;": "ñ",
    "&Ntilde;": "Ñ",
    "&uuml;": "ü",
    "&Uuml;": "Ü",
    "&sup2;": "²",
    "&deg;": "°",
    "&middot;": "·",
  };

  return str.replace(/&[a-zA-Z0-9#]+;/g, (entity) => {
    if (named[entity]) return named[entity];
    if (entity.startsWith("&#x") || entity.startsWith("&#X")) {
      const code = parseInt(entity.slice(3, -1), 16);
      return Number.isFinite(code) ? String.fromCodePoint(code) : entity;
    }
    if (entity.startsWith("&#")) {
      const code = parseInt(entity.slice(2, -1), 10);
      return Number.isFinite(code) ? String.fromCodePoint(code) : entity;
    }
    return entity;
  });
}
