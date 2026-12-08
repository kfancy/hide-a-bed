export function setup(designDocs: any, dbname: any): Promise<{
    bulkSave: any;
    bulkGet: any;
    bulkGetDictionary: any;
    bulkSaveTransaction: any;
    put: any;
    get: any;
    patch: any;
    patchDangerously: any;
    getAtRev: any;
    createQuery: any;
    bulkRemove: any;
    query: any;
    queryStream: any;
    bindConfig: any;
    createLock: (_config: any, _docId: any, _options: any) => Promise<boolean>;
    removeLock: (_config: any, _docId: any, _options: any) => Promise<void>;
    watchDocs: (_config: any, _docIds: any, _onChange: any, _options?: {}) => {
        on: (event: any, listener: any) => any;
        removeListener: (event: any, listener: any) => any;
        stop: () => void;
    };
    changes: (_config: any, _onChange: any, options?: {}) => Promise<{
        on: (event: any, listener: any) => any;
        removeListener: (event: any, listener: any) => any;
        stop: () => void;
    }>;
    teardown: () => Promise<any>;
}>;
//# sourceMappingURL=index.d.mts.map