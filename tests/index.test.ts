// ── External Dependencies & Registrations
import { afterEach, describe, expect, it, vi } from 'vitest';

// ── DPUse Framework
import type { DelimitedTextReadingConfig } from '@dpuse/dpuse-shared';
import { findNodeErrorId } from '@dpuse/dpuse-shared';
import type { AuditObjectContentOptions, ConnectorActionName, ConnectorUtilities, DeclaredColumnConfig, GetObjectOptions } from '@dpuse/dpuse-shared';
import type { IndexObjectStructureOptions, ListObjectStructureEntriesOptions } from '@dpuse/dpuse-shared';
import type { ParsedRecordsChunk, PreviewObjectOptions, RetrieveRecordsChunk, RetrieveRecordsOptions } from '@dpuse/dpuse-shared';
import type { RetrieveRecordsSummary, WriteObjectContentOptions } from '@dpuse/dpuse-shared';

// ── Local Framework
import config from '~/config.json';
import { Connector } from '@/index';
import { name as packageName } from '~/package.json';

// ── Types ────────────────────────────────────────────────────────────────────────────────────────────────────────────

// A folder in the stand-in private file system: each name holds a file or another folder.
interface FakeFolderContents {
    [name: string]: FakeFolderContents | File;
}

// A file read held until 'release', with 'started' settled once the read has begun.
interface HeldFileRead {
    release: Promise<void>;
    started: PromiseWithResolvers<undefined>;
}

interface Operation {
    name: string;
    isAbortable: boolean; // Takes the request's signal while it reads a file.
    isChange?: boolean; // Changes the files, so it checks the request's signal before it starts.
    start: (connector: Connector, signal?: AbortSignal) => Promise<unknown>; // 'signal' stands in for the one the engine adds to a request the app names.
}

// ── Mocks ────────────────────────────────────────────────────────────────────────────────────────────────────────────

// Tools are loaded at run time from the engine, so each test supplies the tool it needs, or an 'Error' to make its load
// fail. The shared preview, retrieve and audit functions have their own tests in dpuse-shared, so here they only record
// what the connector hands them.
const tools = vi.hoisted((): { byName: Record<string, unknown> } => ({ byName: {} }));
const shared = vi.hoisted(() => ({
    auditObjectContentWithParser: vi.fn(),
    buildPreviewObjectResult: vi.fn(),
    indexObjectStructureWithParser: vi.fn(),
    listObjectStructureEntriesWithParser: vi.fn(),
    retrieveRecordsWithParser: vi.fn()
}));
vi.mock('@dpuse/dpuse-shared', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    ...shared,
    loadTool: vi.fn((_toolConfigs: unknown, name: string) => {
        const tool = tools.byName[name];
        return tool instanceof Error ? Promise.reject(tool) : Promise.resolve(tool);
    })
}));

// ── Constants ────────────────────────────────────────────────────────────────────────────────────────────────────────

const LAST_MODIFIED_AT = 1_700_000_000_000;
const OBJECT_PATH = '/WDI_Data.csv';
const OBJECT_TEXT = 'country,value\nSpain,12\n';
const JSON_PATH = '/orders.json';
const JSON_TEXT = '0123456789{"a":1}{"b":2}';

// The Data Resource beside 'people.csv', and the columns it states.
const PEOPLE_PATH = '/Shared/Application/people.csv';
const PEOPLE_RESOURCE = {
    dialect: { delimiter: ',', header: true },
    encoding: 'utf-8',
    path: 'people.csv',
    schema: {
        fields: [
            { name: 'personId', title: 'Person ID', type: 'string' },
            { name: 'birthDate', title: 'Birth date', type: 'date' }
        ]
    }
};
const PEOPLE_COLUMN_CONFIGS: DeclaredColumnConfig[] = [
    { dataSubtypeId: 'plain', dataTypeId: 'string', label: 'Person ID', name: 'personId' },
    { dataSubtypeId: 'date', dataTypeId: 'temporal', label: 'Birth date', name: 'birthDate' }
];

// The files folder, listed out of order, because the browser lists a folder's entries in no set order. A file with a
// Data Resource beside it, and a resource with no file, sit in a folder of their own.
const FILES: FakeFolderContents = {
    'orders.json': new File([JSON_TEXT], 'orders.json', { lastModified: LAST_MODIFIED_AT, type: 'application/json' }),
    'WDI_Data.csv': new File([OBJECT_TEXT], 'WDI_Data.csv', { lastModified: LAST_MODIFIED_AT, type: 'text/csv' }),
    'Encoding Samples': {
        README: new File(['Read me.'], 'README', { lastModified: LAST_MODIFIED_AT }),
        'ascii.txt': new File(['Plain text.'], 'ascii.txt', { lastModified: LAST_MODIFIED_AT })
    },
    Shared: {
        Application: {
            'notes.resource.json': new File(['{}'], 'notes.resource.json', { lastModified: LAST_MODIFIED_AT }),
            'people.csv': new File(['personId,birthDate\n'], 'people.csv', { lastModified: LAST_MODIFIED_AT, type: 'text/csv' }),
            'people.resource.json': new File([JSON.stringify(PEOPLE_RESOURCE)], 'people.resource.json', { lastModified: LAST_MODIFIED_AT })
        }
    }
};

const CONNECTOR_UTILITIES: ConnectorUtilities = { hasReadableStreamTransferSupport: () => false, isLogged: false };

// Every action a connector may implement. Typed as a record of 'ConnectorActionName', so the file stops compiling when
// dpuse-shared adds an action until it is listed here.
const CONNECTOR_ACTION_NAMES = Object.keys({
    auditObjectContent: true,
    closeStore: true,
    createFolder: true,
    createObject: true,
    describeConnection: true,
    dropFolder: true,
    dropObject: true,
    findObject: true,
    getInfo: true,
    getObject: true,
    getReadableStream: true,
    getRecord: true,
    indexObjectStructure: true,
    listNodes: true,
    listObjectStructureEntries: true,
    loadObjectRecords: true,
    openStore: true,
    previewObject: true,
    queryRecords: true,
    removeRecords: true,
    renameNode: true,
    retrieveRecords: true,
    upsertRecords: true,
    writeObjectContent: true
} satisfies Record<ConnectorActionName, true>);

const EMPTY_SUMMARY: RetrieveRecordsSummary = { recordCount: 0 };

// The actions that do work, in the order a user meets them. The shared parsers are mocked, so each is given a result for
// when the file read succeeds.
const OPERATIONS: Operation[] = [
    {
        name: 'listNodes',
        isAbortable: false,
        start: (connector) => connector.listNodes({ folderPath: '' })
    },
    {
        name: 'getObject',
        isAbortable: true,
        start: (connector, signal) => connector.getObject(buildGetObjectOptions(OBJECT_PATH, signal))
    },
    {
        name: 'getReadableStream',
        isAbortable: true,
        start: (connector, signal) => connector.getReadableStream({ path: OBJECT_PATH, signal })
    },
    {
        name: 'previewObject',
        isAbortable: true,
        start: (connector, signal) => {
            tools.byName['file-previewer'] = { previewBlob: vi.fn().mockResolvedValue({}) };
            return connector.previewObject(buildPreviewOptions({ signal }));
        }
    },
    {
        name: 'indexObjectStructure',
        isAbortable: true,
        start: (connector, signal) => connector.indexObjectStructure(buildIndexStructureOptions({ signal }), vi.fn())
    },
    {
        name: 'listObjectStructureEntries',
        isAbortable: true,
        start: (connector, signal) => connector.listObjectStructureEntries(buildListStructureOptions({ signal }))
    },
    {
        name: 'retrieveRecords',
        isAbortable: true,
        start: (connector, signal) => {
            shared.retrieveRecordsWithParser.mockImplementation(() => buildRetrieval([], EMPTY_SUMMARY));
            return readRetrieval(connector.retrieveRecords(buildRetrieveOptions({ signal })));
        }
    },
    {
        name: 'auditObjectContent',
        isAbortable: true,
        start: (connector, signal) => connector.auditObjectContent(buildAuditOptions({ signal }), vi.fn())
    },
    {
        name: 'writeObjectContent',
        isAbortable: false,
        isChange: true,
        start: (connector, signal) => connector.writeObjectContent(buildWriteOptions({ signal }), new Blob(['a,b\n']), vi.fn())
    },
    {
        name: 'createFolder',
        isAbortable: false,
        isChange: true,
        start: (connector, signal) => connector.createFolder({ path: '/Imports', signal })
    },
    {
        name: 'renameNode',
        isAbortable: false,
        isChange: true,
        start: (connector, signal) => connector.renameNode({ name: 'indicators.csv', path: OBJECT_PATH, signal })
    },
    {
        name: 'dropObject',
        isAbortable: false,
        isChange: true,
        start: (connector, signal) => connector.dropObject({ path: OBJECT_PATH, signal })
    },
    {
        name: 'dropFolder',
        isAbortable: false,
        isChange: true,
        start: (connector, signal) => connector.dropFolder({ path: '/Encoding Samples', signal })
    }
];
const ABORTABLE_OPERATIONS = OPERATIONS.filter((operation) => operation.isAbortable);
const CHANGE_OPERATIONS = OPERATIONS.filter((operation) => operation.isChange === true);

// How the user chose to read delimited text, which a preview hands on with their other choices.
const DELIMITED_TEXT_READING_CONFIG: DelimitedTextReadingConfig = {
    commentCharacter: '#',
    escapeCharacter: undefined,
    hasRelaxedQuotes: false,
    maxRecordLength: undefined,
    quoteCharacter: "'",
    recordDelimiter: undefined,
    recordLimit: 100,
    shouldSkipEmptyLines: true,
    shouldSkipEmptyRecords: false,
    skippedLineCount: 2,
    trimSpacesId: 'both',
    unevenRecordsId: 'keep'
};

// ── State ────────────────────────────────────────────────────────────────────────────────────────────────────────────

// Set by 'holdFileReads', so every file read waits until the test releases it.
const fileReads: { held: HeldFileRead | undefined } = { held: undefined };
const fileMoves = { isSupported: true }; // Cleared to stand in for a browser whose file handles have no 'move'.

// ── Tests ────────────────────────────────────────────────────────────────────────────────────────────────────────────

describe('Connector', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
        tools.byName = {};
        fileReads.held = undefined;
        fileMoves.isSupported = true;
        for (const mock of Object.values(shared)) mock.mockReset();
    });

    // The app reads 'config.json' to decide which actions it can ask the connector for.
    describe('config', () => {
        it('lists exactly the actions the connector implements', () => {
            const connector = createConnector() as unknown as Record<string, unknown>;
            const implementedActionNames = CONNECTOR_ACTION_NAMES.filter((actionName) => typeof connector[actionName] === 'function');

            expect(new Set(config.actionNames)).toEqual(new Set(implementedActionNames));
        });

        it('is identified by the package name, without its scope', () => {
            expect(`@dpuse/${config.id}`).toBe(packageName);
        });
    });

    // The engine gives each request the app names a signal of its own, so each can be stopped without touching another.
    // Opening a file cannot be stopped part-way, so a request aborted while its file opens stops once it is open.
    describe('abort', () => {
        it.each(ABORTABLE_OPERATIONS)('stops a running $name when its request is aborted', async ({ start }) => {
            stubFileSystem();
            const release = Promise.withResolvers<undefined>();
            const started = holdFileReads(release.promise);
            const abortController = new AbortController();

            const operation = start(createConnector(), abortController.signal);
            await started;
            abortController.abort();
            release.resolve(undefined);

            await expect(operation).rejects.toMatchObject({ name: 'AbortError' });
        });

        it.each(ABORTABLE_OPERATIONS)('leaves a running $name alone when another request on the same connector is aborted', async ({ start }) => {
            stubFileSystem();
            const release = Promise.withResolvers<undefined>();
            const started = holdFileReads(release.promise);
            const connector = createConnector();
            const laterAbortController = new AbortController();

            const earlierOperation = start(connector, new AbortController().signal);
            await started;
            const laterOperation = connector.getReadableStream({ path: OBJECT_PATH, signal: laterAbortController.signal });
            laterAbortController.abort();
            release.resolve(undefined);

            await expect(laterOperation).rejects.toMatchObject({ name: 'AbortError' });
            await expect(earlierOperation).resolves.not.toThrow();
        });

        it.each(CHANGE_OPERATIONS)('changes nothing when $name starts on an aborted request', async ({ start }) => {
            const contents = stubFileSystem();
            const pathsBefore = listFakePaths(contents);

            await expect(start(createConnector(), AbortSignal.abort())).rejects.toMatchObject({ name: 'AbortError' });
            expect(listFakePaths(contents)).toEqual(pathsBefore);
        });
    });

    // The browser can fail with a value that is not an 'Error'. The app expects an 'Error', so each action converts it.
    describe('failures', () => {
        it.each(OPERATIONS)('passes on a failure in $name as an Error', async ({ start }) => {
            const failure = 'Storage unavailable.';
            vi.stubGlobal('navigator', { storage: { getDirectory: vi.fn().mockRejectedValue(failure) } });

            await expect(start(createConnector())).rejects.toEqual(new Error(failure));
        });
    });

    describe('listNodes', () => {
        it('lists the folders and then the files at the root, each by name', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '' });

            expect(result).toEqual({
                connectionNodeConfigs: [
                    {
                        childCount: 2,
                        description: '',
                        extension: undefined,
                        folderPath: '',
                        icon: null,
                        iconDark: null,
                        id: '/Encoding Samples',
                        label: 'Encoding Samples',
                        lastModifiedAt: undefined,
                        mimeType: undefined,
                        name: 'Encoding Samples',
                        size: undefined,
                        typeId: 'folder'
                    },
                    expect.objectContaining({ id: '/Shared', typeId: 'folder' }) as unknown,
                    expect.objectContaining({ id: '/orders.json', typeId: 'object' }) as unknown,
                    {
                        childCount: undefined,
                        description: '',
                        extension: 'csv',
                        folderPath: '',
                        icon: null,
                        iconDark: null,
                        id: OBJECT_PATH,
                        label: 'WDI_Data.csv',
                        lastModifiedAt: LAST_MODIFIED_AT,
                        mimeType: 'text/csv',
                        name: 'WDI_Data',
                        size: OBJECT_TEXT.length,
                        typeId: 'object'
                    }
                ],
                cursor: undefined,
                isMore: false,
                totalCount: 4
            });
        });

        it('names each item in a folder by its path, which is also its id', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '/Encoding Samples' });

            expect(result.connectionNodeConfigs).toContainEqual(expect.objectContaining({ folderPath: '/Encoding Samples', id: '/Encoding Samples/ascii.txt' }));
        });

        it('gives no MIME type for a file the browser gives none for', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '/Encoding Samples' });

            expect(result.connectionNodeConfigs).toContainEqual(expect.objectContaining({ label: 'ascii.txt', mimeType: undefined }));
        });

        it('lists a file with no extension under its full name', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '/Encoding Samples' });

            expect(result.connectionNodeConfigs).toContainEqual(expect.objectContaining({ extension: undefined, label: 'README', name: 'README' }));
        });

        // A resource file describes the file beside it rather than being data, so the listing shows only that file, marked
        // with its own icon.
        it('leaves out a resource file beside the file it describes, and marks that file', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '/Shared/Application' });

            expect(result.connectionNodeConfigs.map(({ label }) => label)).toEqual(['notes.resource.json', 'people.csv']);
            expect(result.connectionNodeConfigs[1]?.icon).toContain('<svg');
            expect(result.connectionNodeConfigs[1]?.iconDark).toContain('<svg');
            expect(result.totalCount).toBe(2);
        });

        it('lists a resource file with no file to describe, as a plain file', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '/Shared/Application' });

            expect(result.connectionNodeConfigs[0]).toMatchObject({ icon: null, iconDark: null, label: 'notes.resource.json' });
        });

        it('counts only what a folder lists, without the resource files it leaves out', async () => {
            stubFileSystem({ Application: (FILES['Shared'] as FakeFolderContents)['Application'] as FakeFolderContents });

            const result = await createConnector().listNodes({ folderPath: '' });

            expect(result.connectionNodeConfigs[0]?.childCount).toBe(2);
        });

        it('lists nothing before the user has added a file, because the files folder does not exist yet', async () => {
            vi.stubGlobal('navigator', { storage: { getDirectory: () => Promise.resolve(buildFakeFolder('', {})) } });

            const result = await createConnector().listNodes({ folderPath: '' });

            expect(result).toEqual({ connectionNodeConfigs: [], cursor: undefined, isMore: false, totalCount: 0 });
        });

        it('lists nothing for a folder that does not exist', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: '/missing' });

            expect(result.connectionNodeConfigs).toEqual([]);
        });

        it('lists nothing for a path that names a file', async () => {
            stubFileSystem();

            const result = await createConnector().listNodes({ folderPath: OBJECT_PATH });

            expect(result.connectionNodeConfigs).toEqual([]);
        });

        it("passes on the browser's failure to open its private file system", async () => {
            vi.stubGlobal('navigator', { storage: { getDirectory: vi.fn().mockRejectedValue(new DOMException('Storage is disabled.', 'SecurityError')) } });

            await expect(createConnector().listNodes({ folderPath: '' })).rejects.toThrow('Storage is disabled.');
        });
    });

    describe('getObject', () => {
        it("returns a file's path, which is its id", async () => {
            stubFileSystem();

            expect(await createConnector().getObject(buildGetObjectOptions('/Encoding Samples/ascii.txt'))).toEqual({ path: '/Encoding Samples/ascii.txt' });
        });

        it('rejects a file that does not exist', async () => {
            stubFileSystem();

            await expect(createConnector().getObject(buildGetObjectOptions('/missing.csv'))).rejects.toThrow("File '/missing.csv' not found.");
        });

        it('finds only files, not a folder', async () => {
            stubFileSystem();

            await expect(createConnector().getObject(buildGetObjectOptions('/Encoding Samples'))).rejects.toThrow("File '/Encoding Samples' not found.");
        });
    });

    describe('getReadableStream', () => {
        it("streams the file's content", async () => {
            stubFileSystem();

            const stream = await createConnector().getReadableStream({ path: OBJECT_PATH });

            expect(await new Response(stream).text()).toBe(OBJECT_TEXT);
        });

        it('stops the stream when its request is aborted', async () => {
            stubFileSystem();
            const abortController = new AbortController();

            const stream = await createConnector().getReadableStream({ path: OBJECT_PATH, signal: abortController.signal });
            abortController.abort();

            await expect(new Response(stream).text()).rejects.toMatchObject({ name: 'AbortError' });
        });

        it('fails when the file does not exist', async () => {
            stubFileSystem();

            await expect(createConnector().getReadableStream({ path: '/missing.csv' })).rejects.toThrow("File '/missing.csv' not found.");
        });
    });

    describe('previewObject', () => {
        it("hands the file previewer the file with the user's choices, then builds the preview with the parser they chose", async () => {
            stubFileSystem();
            const filePreview = { bytes: new Uint8Array(4), dataFormatId: 'dtv', text: 'a,b\n' };
            const previewBlob = vi.fn().mockResolvedValue(filePreview);
            tools.byName['file-previewer'] = { previewBlob };
            const previewObjectResult = { dataFormatId: 'dtv' };
            shared.buildPreviewObjectResult.mockResolvedValue(previewObjectResult);
            const options = buildPreviewOptions({
                canReuseBytes: true,
                chunkSize: 4096,
                dataFormatId: 'dtv',
                delimitedTextReadingConfig: DELIMITED_TEXT_READING_CONFIG, encodingId: 'utf-8',
                mimeType: 'text/csv',
                parserId: 'dpuse-tool-adaltas-csv-reader'
            });

            expect(await createConnector().previewObject(options)).toBe(previewObjectResult);
            expect(previewBlob).toHaveBeenCalledWith(FILES['WDI_Data.csv'], 'WDI_Data.csv', expect.any(AbortSignal), 4096, 'text/csv', 'utf-8');
            expect(shared.buildPreviewObjectResult).toHaveBeenCalledWith(
                expect.objectContaining({
                    declaredColumnConfigs: undefined,
                    declaredReadingConfig: undefined,
                    filePreview,
                    readingChoiceConfig: expect.objectContaining({ delimitedTextReadingConfig: DELIMITED_TEXT_READING_CONFIG, parserId: 'dpuse-tool-adaltas-csv-reader' }) as unknown,
                    sourceWaitDuration: expect.any(Number) as number, // Finding the resource and opening the file, for the first audit's wait.
                    startDuration: expect.any(Number) as number, // Loading the previewer, for the first audit's start.
                    toolConfigs: []
                })
            );
        });

        // A file's resource says how it is read, so it replaces the user's choices of format, encoding and delimiter.
        it('previews a file with a resource beside it as the resource says, with the columns it states', async () => {
            stubFileSystem();
            const previewBlob = vi.fn().mockResolvedValue({});
            tools.byName['file-previewer'] = { previewBlob };

            await createConnector().previewObject(buildPreviewOptions({ dataFormatId: 'json', encodingId: 'utf-16le', path: PEOPLE_PATH, valueDelimiterId: ';' }));

            expect(previewBlob).toHaveBeenCalledWith(expect.any(File), 'people.csv', expect.any(AbortSignal), undefined, undefined, 'utf-8');
            expect(shared.buildPreviewObjectResult).toHaveBeenCalledWith(
                expect.objectContaining({
                    declaredColumnConfigs: PEOPLE_COLUMN_CONFIGS,
                    declaredReadingConfig: { dataFormatId: 'dtv', encodingId: 'utf-8', hasHeaders: true, valueDelimiterId: ',' }
                })
            );
        });

        it('fails when the resource cannot be read, rather than reading the file without it', async () => {
            stubFileSystem({ 'people.csv': new File(['a\n'], 'people.csv'), 'people.resource.json': new File(['{'], 'people.resource.json') });
            tools.byName['file-previewer'] = { previewBlob: vi.fn().mockResolvedValue({}) };

            await expect(createConnector().previewObject(buildPreviewOptions({ path: '/people.csv' }))).rejects.toThrow(SyntaxError);
            expect(shared.buildPreviewObjectResult).not.toHaveBeenCalled();
        });

        it('hands on the part of a nested file the user chose to read as the table', async () => {
            stubFileSystem();
            tools.byName['file-previewer'] = { previewBlob: vi.fn().mockResolvedValue({}) };

            await createConnector().previewObject(buildPreviewOptions({ dataFormatId: 'json', path: JSON_PATH, structurePath: ['orders'] }));

            expect(shared.buildPreviewObjectResult).toHaveBeenCalledWith(
                expect.objectContaining({ readingChoiceConfig: expect.objectContaining({ structurePath: ['orders'] }) as unknown })
            );
        });

        it('fails when the file does not exist, before loading the file previewer', async () => {
            stubFileSystem();
            const previewBlob = vi.fn();
            tools.byName['file-previewer'] = { previewBlob };

            await expect(createConnector().previewObject(buildPreviewOptions({ path: '/missing.csv' }))).rejects.toThrow("File '/missing.csv' not found.");
            expect(previewBlob).not.toHaveBeenCalled();
        });

        it('fails when the file previewer tool cannot be loaded', async () => {
            stubFileSystem();
            tools.byName['file-previewer'] = new Error('Failed to load the file previewer.');

            await expect(createConnector().previewObject(buildPreviewOptions())).rejects.toThrow('Failed to load the file previewer.');
            expect(shared.buildPreviewObjectResult).not.toHaveBeenCalled();
        });
    });

    describe('indexObjectStructure', () => {
        it('maps the structure of the whole file with the parser that read its preview', async () => {
            stubFileSystem();
            const structureIndex = { byteCount: JSON_TEXT.length, nodes: [] };
            const streamTexts: string[] = [];
            shared.indexObjectStructureWithParser.mockImplementation(async ({ stream }: { stream: ReadableStream<Uint8Array> }) => {
                streamTexts.push(await new Response(stream).text());
                return structureIndex;
            });
            const chunk = vi.fn();
            const options = buildIndexStructureOptions({ parserId: 'dpuse-tool-streamparser-json-reader' });

            expect(await createConnector().indexObjectStructure(options, chunk)).toBe(structureIndex);
            expect(shared.indexObjectStructureWithParser).toHaveBeenCalledWith({
                onProgress: chunk,
                options,
                signal: expect.any(AbortSignal) as AbortSignal,
                stream: expect.any(ReadableStream) as ReadableStream,
                toolConfigs: []
            });
            expect(streamTexts).toEqual([JSON_TEXT]);
        });

        it('fails when the file does not exist', async () => {
            stubFileSystem();

            await expect(createConnector().indexObjectStructure(buildIndexStructureOptions({ path: '/missing.json' }), vi.fn())).rejects.toThrow("File '/missing.json' not found.");
            expect(shared.indexObjectStructureWithParser).not.toHaveBeenCalled();
        });
    });

    // A page of a large file is read from where the parser's locator says it starts, so the bytes before it are not read.
    describe('listObjectStructureEntries', () => {
        it('reads only the bytes the locator names and lists them with the parser that read its preview', async () => {
            stubFileSystem();
            const listResult = { entries: [], issues: [], nextLocator: undefined };
            const streamText = recordListedStreamText(listResult);
            const options = buildListStructureOptions();

            expect(await createConnector().listObjectStructureEntries(options)).toBe(listResult);
            expect(shared.listObjectStructureEntriesWithParser).toHaveBeenCalledWith(
                expect.objectContaining({ options, signal: expect.any(AbortSignal) as AbortSignal, toolConfigs: [] })
            );
            expect(streamText.value).toBe('{"a":1}');
        });

        it('reads on to the end of the file when the locator has no end', async () => {
            stubFileSystem();
            const streamText = recordListedStreamText({});

            await createConnector().listObjectStructureEntries(buildListStructureOptions({ locator: { endOffset: undefined, startOffset: 10, state: undefined } }));

            expect(streamText.value).toBe('{"a":1}{"b":2}');
        });

        it('fails when the file does not exist', async () => {
            stubFileSystem();

            await expect(createConnector().listObjectStructureEntries(buildListStructureOptions({ path: '/missing.json' }))).rejects.toThrow("File '/missing.json' not found.");
            expect(shared.listObjectStructureEntriesWithParser).not.toHaveBeenCalled();
        });
    });

    describe('retrieveRecords', () => {
        it('reads the file with the parser that read its preview, and hands on its chunks and summary', async () => {
            stubFileSystem();
            const chunks: ParsedRecordsChunk[] = [{ records: [['a']], typeId: 'parsingRecordArray' }];
            const summary = { recordCount: 1 };
            shared.retrieveRecordsWithParser.mockImplementation(() => buildRetrieval(chunks, summary));
            const options = buildRetrieveOptions({ parserId: 'dpuse-tool-adaltas-csv-reader' });
            const retrieval = createConnector().retrieveRecords(options);

            const receivedChunks: RetrieveRecordsChunk[] = [];
            let result = await retrieval.next();
            while (result.done !== true) {
                receivedChunks.push(result.value);
                result = await retrieval.next();
            }

            expect(shared.retrieveRecordsWithParser).toHaveBeenCalledWith({
                options,
                requestWaitDuration: expect.any(Number) as number, // Opening the file, which counts as waiting for data.
                signal: expect.any(AbortSignal) as AbortSignal,
                stream: expect.any(ReadableStream) as ReadableStream,
                toolConfigs: []
            });
            expect(receivedChunks).toEqual(chunks);
            expect(result.value).toBe(summary);
        });

        it('fails when the file does not exist', async () => {
            stubFileSystem();

            const retrieval = createConnector().retrieveRecords(buildRetrieveOptions({ path: '/missing.csv' }));

            await expect(readRetrieval(retrieval)).rejects.toThrow("File '/missing.csv' not found.");
            expect(shared.retrieveRecordsWithParser).not.toHaveBeenCalled();
        });

        it('passes on a failure to read the records', async () => {
            stubFileSystem();
            shared.retrieveRecordsWithParser.mockImplementation(() => buildRetrieval([], new Error('Bad CSV.')));

            const retrieval = createConnector().retrieveRecords(buildRetrieveOptions());

            await expect(readRetrieval(retrieval)).rejects.toThrow('Bad CSV.');
        });
    });

    describe('auditObjectContent', () => {
        it('audits the file with the parser that read its preview', async () => {
            stubFileSystem();
            const auditResult = { contentAuditConfig: { recordCount: 2 }, hasHeaders: true };
            shared.auditObjectContentWithParser.mockResolvedValue(auditResult);
            const chunk = vi.fn();
            const options = buildAuditOptions({ hasHeaders: true });

            expect(await createConnector().auditObjectContent(options, chunk)).toBe(auditResult);
            expect(shared.auditObjectContentWithParser).toHaveBeenCalledWith(
                expect.objectContaining({
                    declaredColumnConfigs: undefined,
                    onProgress: chunk,
                    options,
                    requestWaitDuration: expect.any(Number) as number, // Finding the resource and opening the file, which count as waiting for data.
                    stream: expect.any(ReadableStream) as ReadableStream,
                    toolConfigs: []
                })
            );
        });

        it('hands the auditor the columns the resource beside the file states', async () => {
            stubFileSystem();

            await createConnector().auditObjectContent(buildAuditOptions({ path: PEOPLE_PATH }), vi.fn());

            expect(shared.auditObjectContentWithParser).toHaveBeenCalledWith(expect.objectContaining({ declaredColumnConfigs: PEOPLE_COLUMN_CONFIGS }));
        });

        it('fails when the file does not exist', async () => {
            stubFileSystem();

            await expect(createConnector().auditObjectContent(buildAuditOptions({ path: '/missing.csv' }), vi.fn())).rejects.toThrow("File '/missing.csv' not found.");
            expect(shared.auditObjectContentWithParser).not.toHaveBeenCalled();
        });

        it('passes on a failure to read the content', async () => {
            stubFileSystem();
            shared.auditObjectContentWithParser.mockRejectedValue(new Error('Bad CSV.'));

            await expect(createConnector().auditObjectContent(buildAuditOptions(), vi.fn())).rejects.toThrow('Bad CSV.');
        });
    });
    describe('writeObjectContent', () => {
        it('writes a new file, making the folders above it, and reports the bytes written', async () => {
            const contents = stubFileSystem();
            const chunk = vi.fn<(byteCount: number) => void>();

            await createConnector().writeObjectContent(buildWriteOptions({ path: '/Imports/2026/sales.csv' }), new Blob([OBJECT_TEXT]), chunk);

            expect(await readFakeFile(contents, '/Imports/2026/sales.csv')).toBe(OBJECT_TEXT);
            expect(chunk.mock.calls.reduce((byteCount, [chunkByteCount]) => byteCount + chunkByteCount, 0)).toBe(OBJECT_TEXT.length);
        });

        it('replaces a file when asked to', async () => {
            const contents = stubFileSystem();

            await createConnector().writeObjectContent(buildWriteOptions({ canReplace: true, path: OBJECT_PATH }), new Blob(['new']), vi.fn());

            expect(await readFakeFile(contents, OBJECT_PATH)).toBe('new');
        });

        // The node error lets the app ask the user whether to replace the file.
        it('leaves a file alone and says the name is taken when not asked to replace it', async () => {
            const contents = stubFileSystem();

            const error = await readFailure(createConnector().writeObjectContent(buildWriteOptions({ path: OBJECT_PATH }), new Blob(['new']), vi.fn()));

            expect(error).toMatchObject({ message: "'/WDI_Data.csv' already exists." });
            expect(findNodeErrorId(error)).toBe('nameTaken');
            expect(await readFakeFile(contents, OBJECT_PATH)).toBe(OBJECT_TEXT);
        });

        it('says the name is taken by a folder, even when asked to replace', async () => {
            stubFileSystem();

            const error = await readFailure(createConnector().writeObjectContent(buildWriteOptions({ canReplace: true, path: '/Shared' }), new Blob(['new']), vi.fn()));

            expect(findNodeErrorId(error)).toBe('nameTaken');
        });

        it('says the name is taken when a file stands where a folder above it would go', async () => {
            stubFileSystem();

            const error = await readFailure(createConnector().writeObjectContent(buildWriteOptions({ path: `${OBJECT_PATH}/sales.csv` }), new Blob(['new']), vi.fn()));

            expect(error).toMatchObject({ message: "A file already has the path '/WDI_Data.csv'." });
            expect(findNodeErrorId(error)).toBe('nameTaken');
        });

        it('leaves a file it was replacing as it was when the write is aborted part-way', async () => {
            const contents = stubFileSystem();
            const abortController = new AbortController();
            const options = buildWriteOptions({ canReplace: true, path: OBJECT_PATH, signal: abortController.signal });

            await expect(
                createConnector().writeObjectContent(options, new Blob(['new']), () => {
                    abortController.abort();
                })
            ).rejects.toMatchObject({ name: 'AbortError' });
            expect(await readFakeFile(contents, OBJECT_PATH)).toBe(OBJECT_TEXT);
        });

        it('leaves no new file behind when the write is aborted part-way', async () => {
            const contents = stubFileSystem();
            const abortController = new AbortController();
            const options = buildWriteOptions({ path: '/sales.csv', signal: abortController.signal });

            await expect(
                createConnector().writeObjectContent(options, new Blob(['new']), () => {
                    abortController.abort();
                })
            ).rejects.toMatchObject({ name: 'AbortError' });
            expect(findFakeEntry(contents, '/sales.csv')).toBeUndefined();
        });
    });

    describe('createFolder', () => {
        it('makes a folder and any folder above it that is missing', async () => {
            const contents = stubFileSystem();

            await createConnector().createFolder({ path: '/Imports/2026' });

            expect(findFakeEntry(contents, '/Imports/2026')).toEqual({});
        });

        it('leaves a folder that is already there as it is', async () => {
            const contents = stubFileSystem();

            await createConnector().createFolder({ path: '/Encoding Samples' });

            expect(listFakePaths(contents)).toEqual(listFakePaths(FILES));
        });

        it('says the name is taken when a file has the path', async () => {
            stubFileSystem();

            const error = await readFailure(createConnector().createFolder({ path: OBJECT_PATH }));

            expect(findNodeErrorId(error)).toBe('nameTaken');
        });
    });

    describe('renameNode', () => {
        it('renames a file in its folder and returns its new path', async () => {
            const contents = stubFileSystem();

            expect(await createConnector().renameNode({ name: 'indicators.csv', path: OBJECT_PATH })).toEqual({ path: '/indicators.csv' });
            expect(await readFakeFile(contents, '/indicators.csv')).toBe(OBJECT_TEXT);
            expect(findFakeEntry(contents, OBJECT_PATH)).toBeUndefined();
        });

        it('copies a file and removes the original in a browser that cannot move files', async () => {
            fileMoves.isSupported = false;
            const contents = stubFileSystem();

            await createConnector().renameNode({ name: 'indicators.csv', path: OBJECT_PATH });

            expect(await readFakeFile(contents, '/indicators.csv')).toBe(OBJECT_TEXT);
            expect(findFakeEntry(contents, OBJECT_PATH)).toBeUndefined();
        });

        it('renames a folder with everything in it', async () => {
            const contents = stubFileSystem();

            expect(await createConnector().renameNode({ name: 'Common', path: '/Shared' })).toEqual({ path: '/Common' });
            expect(listFakePaths(contents)).toEqual(
                listFakePaths(FILES)
                    .map((path) => path.replace(/^\/Shared/u, '/Common'))
                    .toSorted(comparePaths)
            );
        });

        it("gives a file's resource the new name too, so it stays beside the file", async () => {
            const contents = stubFileSystem();

            await createConnector().renameNode({ name: 'staff.csv', path: PEOPLE_PATH });

            expect(listFakePaths(contents)).toEqual(expect.arrayContaining(['/Shared/Application/staff.csv', '/Shared/Application/staff.resource.json']));
            expect(findFakeEntry(contents, '/Shared/Application/people.resource.json')).toBeUndefined();
        });

        it('leaves a resource that another file shares', async () => {
            const contents = stubFileSystem({
                'people.csv': new File(['a\n'], 'people.csv'),
                'people.json': new File(['[]'], 'people.json'),
                'people.resource.json': new File(['{}'], 'people.resource.json')
            });

            await createConnector().renameNode({ name: 'staff.csv', path: '/people.csv' });

            expect(listFakePaths(contents)).toEqual(['/people.json', '/people.resource.json', '/staff.csv']);
        });

        it('says the name is taken when a file or folder in the same folder has it', async () => {
            const contents = stubFileSystem();

            const error = await readFailure(createConnector().renameNode({ name: 'orders.json', path: OBJECT_PATH }));

            expect(findNodeErrorId(error)).toBe('nameTaken');
            expect(listFakePaths(contents)).toEqual(listFakePaths(FILES));
        });

        it.each(['', '.', '..', 'a/b', String.raw`a\b`])("rejects '%s' as a name", async (name) => {
            stubFileSystem();

            await expect(createConnector().renameNode({ name, path: OBJECT_PATH })).rejects.toThrow(`'${name}' isn't a valid name.`);
        });

        it('fails when the file or folder does not exist', async () => {
            stubFileSystem();

            await expect(createConnector().renameNode({ name: 'other.csv', path: '/missing.csv' })).rejects.toThrow("'/missing.csv' not found.");
        });
    });

    describe('dropObject', () => {
        it('drops a file', async () => {
            const contents = stubFileSystem();

            await createConnector().dropObject({ path: OBJECT_PATH });

            expect(findFakeEntry(contents, OBJECT_PATH)).toBeUndefined();
        });

        it("drops a file's resource with it", async () => {
            const contents = stubFileSystem();

            await createConnector().dropObject({ path: PEOPLE_PATH });

            expect(listFakePaths(contents)).toEqual(listFakePaths(FILES).filter((path) => !path.startsWith('/Shared/Application/people.')));
        });

        it('fails for a folder', async () => {
            stubFileSystem();

            await expect(createConnector().dropObject({ path: '/Shared' })).rejects.toThrow("File '/Shared' not found.");
        });
    });

    describe('dropFolder', () => {
        it('drops a folder and everything in it', async () => {
            const contents = stubFileSystem();

            await createConnector().dropFolder({ path: '/Shared' });

            expect(listFakePaths(contents)).toEqual(listFakePaths(FILES).filter((path) => !path.startsWith('/Shared')));
        });

        it.each(['', '/'])("refuses to drop the files folder as '%s'", async (path) => {
            stubFileSystem();

            await expect(createConnector().dropFolder({ path })).rejects.toThrow("The files folder can't be dropped.");
        });

        it('fails for a file', async () => {
            stubFileSystem();

            await expect(createConnector().dropFolder({ path: OBJECT_PATH })).rejects.toThrow(`Folder '${OBJECT_PATH}' not found.`);
        });
    });
});

// ── Helpers ──────────────────────────────────────────────────────────────────────────────────────────────────────────

function createConnector(): Connector {
    return new Connector(CONNECTOR_UTILITIES, []);
}

function buildAuditOptions(overrides: Partial<AuditObjectContentOptions> = {}): AuditObjectContentOptions {
    return {
        byteLimit: undefined,
        chunkSize: undefined,
        dataFormatId: 'dtv',
        encodingId: 'utf-8',
        hasHeaders: undefined,
        parserId: undefined,
        path: OBJECT_PATH,
        stopSignal: undefined,
        supportsTransferableStreams: false,
        valueDelimiterId: ',',
        ...overrides
    };
}

function buildGetObjectOptions(id: string, signal?: AbortSignal): GetObjectOptions {
    return signal == null ? { id } : { id, signal };
}

function buildIndexStructureOptions(overrides: Partial<IndexObjectStructureOptions> = {}): IndexObjectStructureOptions {
    return { dataFormatId: 'json', encodingId: 'utf-8', parserId: undefined, path: JSON_PATH, ...overrides };
}

function buildListStructureOptions(overrides: Partial<ListObjectStructureEntriesOptions> = {}): ListObjectStructureEntriesOptions {
    return {
        dataFormatId: 'json',
        entryCount: 50,
        locator: { endOffset: 17, startOffset: 10, state: undefined },
        maxValueLength: undefined,
        parserId: undefined,
        path: JSON_PATH,
        structurePath: ['orders'],
        ...overrides
    };
}

function buildPreviewOptions(overrides: Partial<PreviewObjectOptions> = {}): PreviewObjectOptions {
    return {
        canReuseBytes: false,
        chunkSize: undefined,
        dataFormatId: undefined,
        encodingId: undefined,
        extension: undefined,
        mimeType: undefined,
        parserId: undefined,
        path: OBJECT_PATH,
        valueDelimiterId: undefined,
        ...overrides
    };
}

function buildWriteOptions(overrides: Partial<WriteObjectContentOptions> = {}): WriteObjectContentOptions {
    return { canReplace: false, path: '/sales.csv', ...overrides };
}

function buildRetrieveOptions(overrides: Partial<RetrieveRecordsOptions> = {}): RetrieveRecordsOptions {
    return { chunkSize: undefined, dataFormatId: 'dtv', encodingId: 'utf-8', parserId: undefined, path: OBJECT_PATH, valueDelimiterId: ',', ...overrides };
}

// Reads a retrieval through, as the engine does, and returns its summary.
async function readRetrieval(retrieval: AsyncGenerator<unknown, RetrieveRecordsSummary>): Promise<RetrieveRecordsSummary> {
    let result = await retrieval.next();
    while (result.done !== true) result = await retrieval.next();
    return result.value;
}

// A parser's read that yields the chunks given, then returns the summary or fails with the error.
async function* buildRetrieval(chunks: ParsedRecordsChunk[], ending: Error | RetrieveRecordsSummary): AsyncGenerator<ParsedRecordsChunk, RetrieveRecordsSummary> {
    for (const chunk of chunks) {
        await Promise.resolve(); // Hands each chunk over a turn later, as a parser reading a stream does.
        yield chunk;
    }
    if (ending instanceof Error) throw ending;
    return ending;
}

// Makes the structure lister read the stream it is handed, and return the result given. The text read is put in the
// object returned.
function recordListedStreamText(listResult: unknown): { value: string | undefined } {
    const streamText: { value: string | undefined } = { value: undefined };
    shared.listObjectStructureEntriesWithParser.mockImplementation(async ({ stream }: { stream: ReadableStream<Uint8Array> }) => {
        streamText.value = await new Response(stream).text();
        return listResult;
    });
    return streamText;
}

// Stands in for the browser's private file system, with the files folder holding a copy of the contents given. Returns
// the copy, which the connector's changes go to.
function stubFileSystem(filesFolderContents: FakeFolderContents = FILES): FakeFolderContents {
    const contents = copyFakeFolderContents(filesFolderContents);
    vi.stubGlobal('navigator', { storage: { getDirectory: () => Promise.resolve(buildFakeFolder('', { files: contents })) } });
    return contents;
}

function copyFakeFolderContents(contents: FakeFolderContents): FakeFolderContents {
    return Object.fromEntries(Object.entries(contents).map(([name, entry]) => [name, entry instanceof File ? entry : copyFakeFolderContents(entry)]));
}

function findFakeEntry(contents: FakeFolderContents, path: string): FakeFolderContents | File | undefined {
    let entry: FakeFolderContents | File | undefined = contents;
    for (const name of path.split('/')) {
        if (name !== '') entry = entry == null || entry instanceof File ? undefined : entry[name];
    }
    return entry;
}

async function readFakeFile(contents: FakeFolderContents, path: string): Promise<string> {
    const entry = findFakeEntry(contents, path);
    if (!(entry instanceof File)) throw new TypeError(`No file at '${path}'.`);
    return entry.text();
}

// Every file and folder below a folder, by path, in order.
function listFakePaths(contents: FakeFolderContents, folderPath = ''): string[] {
    return Object.entries(contents)
        .flatMap(([name, entry]) => [`${folderPath}/${name}`, ...(entry instanceof File ? [] : listFakePaths(entry, `${folderPath}/${name}`))])
        .toSorted(comparePaths);
}

function comparePaths(left: string, right: string): number {
    return left.localeCompare(right);
}

async function readFailure(operation: Promise<unknown>): Promise<unknown> {
    try {
        await operation;
    } catch (error) {
        return error;
    }
    throw new Error('The operation did not fail.');
}

// Makes every file read wait for 'release'. Settles once the first read has started.
function holdFileReads(release: Promise<void>): Promise<void> {
    const started = Promise.withResolvers<undefined>();
    fileReads.held = { release, started };
    return started.promise;
}

// The parts of a folder handle the connector uses. A missing name fails with 'NotFoundError', and a name of the wrong
// kind with 'TypeMismatchError', as the browser's do. Changes go to the contents given.
function buildFakeFolder(name: string, contents: FakeFolderContents): FileSystemDirectoryHandle {
    const findEntry = (entryName: string, kind: 'directory' | 'file', canCreate: boolean): FakeFolderContents | File => {
        if (canCreate && contents[entryName] == null) contents[entryName] = kind === 'file' ? new File([], entryName) : {};
        const entry = contents[entryName];
        if (entry == null) throw new DOMException(`'${entryName}' not found.`, 'NotFoundError');
        if (entry instanceof File !== (kind === 'file')) throw new DOMException(`'${entryName}' is the wrong kind.`, 'TypeMismatchError');
        return entry;
    };
    const openFolder = (entryName: string, canCreate: boolean): FileSystemDirectoryHandle =>
        buildFakeFolder(entryName, findEntry(entryName, 'directory', canCreate) as FakeFolderContents);
    const openFile = (entryName: string, canCreate: boolean): FileSystemFileHandle => {
        findEntry(entryName, 'file', canCreate);
        return buildFakeFileHandle(contents, entryName);
    };
    const removeEntry = (entryName: string, options?: FileSystemRemoveOptions): void => {
        const entry = contents[entryName];
        if (entry == null) throw new DOMException(`'${entryName}' not found.`, 'NotFoundError');
        if (!(entry instanceof File) && Object.keys(entry).length > 0 && options?.recursive !== true) {
            throw new DOMException(`'${entryName}' is not empty.`, 'InvalidModificationError');
        }
        Reflect.deleteProperty(contents, entryName);
    };
    const folder = {
        kind: 'directory',
        name,
        getDirectoryHandle: (entryName: string, options?: FileSystemGetDirectoryOptions) => Promise.try(() => openFolder(entryName, options?.create === true)),
        getFileHandle: (entryName: string, options?: FileSystemGetFileOptions) => Promise.try(() => openFile(entryName, options?.create === true)),
        removeEntry: (entryName: string, options?: FileSystemRemoveOptions) =>
            Promise.try(() => {
                removeEntry(entryName, options);
            }),
        values: async function* (): AsyncGenerator<FileSystemDirectoryHandle | FileSystemFileHandle> {
            for (const [entryName, entry] of Object.entries(contents)) {
                await Promise.resolve(); // Hands each entry over a turn later, as the browser does.
                yield entry instanceof File ? buildFakeFileHandle(contents, entryName) : buildFakeFolder(entryName, entry);
            }
        }
    };
    return folder as unknown as FileSystemDirectoryHandle;
}

// The file is looked up when it is read, so a handle sees the file as it is then.
function buildFakeFileHandle(folderContents: FakeFolderContents, name: string): FileSystemFileHandle {
    const moveFile = (newName: string): void => {
        folderContents[newName] = new File([folderContents[name] as File], newName);
        Reflect.deleteProperty(folderContents, name);
    };
    const fileHandle = {
        kind: 'file',
        name,
        createWritable: () => Promise.resolve(buildFakeWritable(folderContents, name)),
        getFile: async (): Promise<File> => {
            const { held } = fileReads;
            if (held != null) {
                held.started.resolve(undefined);
                await held.release;
            }
            return folderContents[name] as File;
        },
        move: fileMoves.isSupported
            ? (newName: string) =>
                  Promise.try(() => {
                      moveFile(newName);
                  })
            : undefined
    };
    return fileHandle as unknown as FileSystemFileHandle;
}

// The browser writes to a temporary file that takes the file's place when the stream closes, and is thrown away when the
// stream is aborted.
function buildFakeWritable(folderContents: FakeFolderContents, name: string): WritableStream<Uint8Array<ArrayBuffer>> {
    const chunks: Uint8Array<ArrayBuffer>[] = [];
    return new WritableStream<Uint8Array<ArrayBuffer>>({
        write: (bytes) => {
            chunks.push(bytes);
        },
        close: () => {
            folderContents[name] = new File(chunks, name);
        }
    });
}
