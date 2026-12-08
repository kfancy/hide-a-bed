"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);
var index_exports = {};
__export(index_exports, {
  setup: () => setup
});
module.exports = __toCommonJS(index_exports);
var import_pouchdb_core = __toESM(require("pouchdb-core"), 1);
var import_pouchdb_adapter_memory = __toESM(require("pouchdb-adapter-memory"), 1);
var import_pouchdb_mapreduce = __toESM(require("pouchdb-mapreduce"), 1);
var import_lodash = __toESM(require("lodash"), 1);
var import_hide_a_bed = require("hide-a-bed");
var import_events = require("events");
const { cloneDeep } = import_lodash.default;
const PouchDB = import_pouchdb_core.default.plugin(import_pouchdb_adapter_memory.default).plugin(import_pouchdb_mapreduce.default);
const {
  BulkSave,
  BulkGet,
  BulkRemove,
  BulkGetDictionary,
  BulkSaveTransaction,
  CouchDoc,
  CouchPut,
  CouchGet,
  SimpleViewQuery,
  SimpleViewQueryStream,
  Patch,
  CouchGetAtRev,
  Bind
} = import_hide_a_bed.schema;
const setup = async (designDocs, dbname) => {
  if (!dbname) dbname = "dbname";
  const db = new PouchDB(dbname, { adapter: "memory" });
  if (designDocs.length) {
    convert(designDocs);
    await db.bulkDocs(convert(designDocs));
  }
  const bulkSave = BulkSave.implement(async (_config, docs) => {
    const results = await db.bulkDocs(docs);
    return results.map((result) => result.error ? { id: result.id, error: result.name, reason: result.message } : result);
  });
  const bulkGet = BulkGet.implement(async (_config, ids, options = {}) => {
    const includeDocs = options?.includeDocs ?? true;
    const resp = await db.allDocs({ include_docs: includeDocs, keys: ids });
    const docSchema = includeDocs ? options?.validate?.docSchema ?? options?.docSchema ?? CouchDoc : void 0;
    if (includeDocs && docSchema && Array.isArray(resp.rows)) {
      resp.rows = resp.rows.map((row) => {
        if (!row.doc) return row;
        return { ...row, doc: docSchema.parse(row.doc) };
      });
    }
    return resp;
  });
  const put = CouchPut.implement(async (_config, doc) => {
    const result = await db.put(doc);
    result.statusCode = 201;
    return result;
  });
  const query = SimpleViewQuery.implement(async (_config, view, options) => {
    const query2 = cloneDeep(options);
    const parts = view.split("/");
    const pouchView = [parts[1], parts[3]].join("/");
    if (options.startkey) query2.startkey = options.startkey;
    if (options.endkey) query2.endkey = options.endkey;
    const results = await db.query(pouchView, query2);
    return results;
  });
  const get = CouchGet.implement(async (_config, id) => {
    try {
      return await db.get(id);
    } catch (error) {
      if (error.status === 404) return null;
      throw error;
    }
  });
  const patch = Patch.implement(async (_config, id, properties) => {
    try {
      const doc = await db.get(id);
      if (!doc) return null;
      if (doc._rev !== properties._rev) {
        const result = {};
        result.ok = false;
        result.error = "conflict";
        result.statusCode = 409;
        return result;
      }
      const updatedDoc = { ...doc, ...properties };
      const results = await db.put(updatedDoc);
      results.statusCode = 200;
      return results;
    } catch (error) {
      if (error.status === 404) return { ok: false, statusCode: 404, error: "notFound" };
      throw error;
    }
  });
  const bulkRemove = BulkRemove.implement(async (_config, ids) => {
    const resp = await bulkGet(_config, ids);
    const rows = resp.rows || [];
    const deleteDocs = rows.map((row) => ({
      ...row.doc,
      _deleted: true
    }));
    const results = await bulkSave(_config, deleteDocs);
    return results;
  });
  const queryStream = SimpleViewQueryStream.implement(async (_config, view, options, onRow) => {
    const query2 = cloneDeep(options);
    const parts = view.split("/");
    const pouchView = [parts[1], parts[3]].join("/");
    if (options.startkey) query2.startkey = options.startkey;
    if (options.endkey) query2.endkey = options.endkey;
    const results = await db.query(pouchView, query2);
    for (const row of results.rows) {
      await onRow(row);
    }
  });
  const getAtRev = CouchGetAtRev.implement(async (_config, id, rev) => {
    try {
      return await db.get(id, { rev });
    } catch (error) {
      if (error.status === 404) return null;
      throw error;
    }
  });
  const bulkGetDictionary = BulkGetDictionary.implement(async (_config, ids, options = {}) => {
    const resp = await bulkGet(_config, ids, options);
    const results = { found: {}, notFound: {} };
    resp.rows.forEach((row) => {
      if (!row.key) return;
      if (row.error) {
        results.notFound[row.key] = row;
        return;
      }
      if (row.doc) {
        results.found[row.id] = row.doc;
      } else {
        results.notFound[row.key] = row;
      }
    });
    return results;
  });
  const bulkSaveTransaction = BulkSaveTransaction.implement(async (_config, docs) => {
    const results = await bulkSave(_config, docs);
    const errors = results.filter((result) => !result.ok);
    if (errors.length) {
      const error = new Error("bulkSaveTransaction failed");
      error.errors = errors;
      throw error;
    }
    return results;
  });
  const bindConfig = Bind.implement((config) => {
    return {
      get: get.bind(null, config),
      getAtRev: getAtRev.bind(null, config),
      put: put.bind(null, config),
      bulkGet: bulkGet.bind(null, config),
      bulkSave: bulkSave.bind(null, config),
      query: query.bind(null, config),
      queryStream: queryStream.bind(null, config),
      patch: patch.bind(null, config),
      patchDangerously: patch.bind(null, config),
      bulkRemove: bulkRemove.bind(null, config),
      bulkGetDictionary: bulkGetDictionary.bind(null, config),
      bulkSaveTransaction: bulkSaveTransaction.bind(null, config)
    };
  });
  const createLock = async (_config, _docId, _options) => {
    if (_config._mockLockSuccess === false) {
      return false;
    }
    if (_config._mockLockError) {
      throw _config._mockLockError;
    }
    return true;
  };
  const removeLock = async (_config, _docId, _options) => {
    if (_config._mockUnlockError) {
      throw _config._mockUnlockError;
    }
  };
  const watchDocs = (_config, _docIds, _onChange, _options = {}) => {
    const emitter = new import_events.EventEmitter();
    if (typeof _config._mockEmitEvent === "function") {
      _config._mockEmitEvent(emitter);
    }
    return {
      on: (event, listener) => emitter.on(event, listener),
      removeListener: (event, listener) => emitter.removeListener(event, listener),
      stop: () => {
        emitter.emit("end", { lastSeq: "now" });
        emitter.removeAllListeners();
      }
    };
  };
  const changes = async (_config, _onChange, options = {}) => {
    const emitter = new import_events.EventEmitter();
    const feed = db.changes({
      since: options.since || "now",
      live: true,
      include_docs: options.include_docs || false
    });
    feed.on("change", (change) => emitter.emit("change", change));
    feed.on("error", (error) => emitter.emit("error", error));
    feed.on("complete", () => emitter.emit("end"));
    return {
      on: (event, listener) => emitter.on(event, listener),
      removeListener: (event, listener) => emitter.removeListener(event, listener),
      stop: () => {
        feed.cancel();
        emitter.removeAllListeners();
      }
    };
  };
  const teardown = async () => {
    return await db.destroy();
  };
  return {
    bulkSave,
    bulkGet,
    bulkGetDictionary,
    bulkSaveTransaction,
    put,
    get,
    patch,
    patchDangerously: patch,
    getAtRev,
    createQuery: import_hide_a_bed.createQuery,
    bulkRemove,
    query,
    queryStream,
    bindConfig,
    createLock,
    removeLock,
    watchDocs,
    changes,
    teardown
  };
};
function convert(designDocs) {
  return designDocs.map((ddoc) => {
    const views = Object.keys(ddoc.views);
    views.forEach((viewName) => {
      const view = ddoc.views[viewName];
      if (view.map) view.map = view.map.toString();
      if (view.reduce) view.reduce = view.reduce.toString();
    });
    return ddoc;
  });
}
