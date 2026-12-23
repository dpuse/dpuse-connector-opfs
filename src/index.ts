// ── DPUse Framework
import type { AuditObjectContentOptions, AuditObjectContentResult, ConnectionNodeConfig } from '@dpuse/dpuse-shared';
import { auditObjectContentWithParser, buildPreviewObjectResult } from '@dpuse/dpuse-shared';
import { ConnectorError, constructNodeError } from '@dpuse/dpuse-shared';
import type { ConnectorInterface, ConnectorUtilities, FilePreviewerInterface } from '@dpuse/dpuse-shared';
import type { CreateFolderOptions, DropFolderOptions, DropObjectOptions } from '@dpuse/dpuse-shared';
import { extractExtensionFromPath, extractPathWithoutExtension, indexObjectStructureWithParser } from '@dpuse/dpuse-shared';
import type { GetObjectOptions, GetObjectResult, GetReadableStreamOptions } from '@dpuse/dpuse-shared';
import type { IndexObjectStructureOptions, ListNodesOptions, ListNodesResult } from '@dpuse/dpuse-shared';
import type { ListObjectStructureEntriesOptions, ListStructureEntriesResult } from '@dpuse/dpuse-shared';
import { listObjectStructureEntriesWithParser, loadTool } from '@dpuse/dpuse-shared';
import { normalizeToError, readTableSchema, resolveRequestSignal, retrieveRecordsWithParser } from '@dpuse/dpuse-shared';
import type { PreviewObjectOptions, PreviewObjectResult, RetrieveRecordsChunk, RetrieveRecordsOptions } from '@dpuse/dpuse-shared';
import type { RenameNodeOptions, RenameNodeResult, WriteObjectContentOptions } from '@dpuse/dpuse-shared';
import type { RetrieveRecordsSummary, StructureIndex, ToolConfig } from '@dpuse/dpuse-shared';

// ── Types ────────────────────────────────────────────────────────────────────────────────────────────────────────────

type FolderEntry = FileSystemDirectoryHandle | FileSystemFileHandle;
type MovableFileHandle = FileSystemFileHandle & { move?: (name: string) => Promise<void> }; // 'move' is not in TypeScript's types yet.
type TableResource = ReturnType<typeof readTableSchema>;

// ── Constants ────────────────────────────────────────────────────────────────────────────────────────────────────────

// The folder in the browser's private file system that holds the user's files. The store connectors keep their
// databases at its root, so the user's files have a folder of their own and the databases are never listed.
const FILES_FOLDER_NAME = 'files';
const RESOURCE_FILE_SUFFIX = '.resource.json'; // A file's Data Resource sits beside it, e.g. 'people.resource.json' for 'people.csv'.

// A file with a resource beside it shows a file with a green tick, in place of the plain file icon, so the user can tell
// it is read as its resource says. The app draws a node's icon as an image, so the colours are written in for each colour
// scheme: the app's muted grey for the file, as its plain file icon has.
const DESCRIBED_FILE_ICON = buildDescribedFileIcon('#52525b', '#16a34a');
const DESCRIBED_FILE_ICON_DARK = buildDescribedFileIcon('#a1a1aa', '#4ade80');

// ── Connectors ───────────────────────────────────────────────────────────────────────────────────────────────────────

// Reads the files the user has added to the browser's private file system (OPFS). A path names a file below the files
// folder, e.g. '/sales/2026.csv', and is also its id. Reading a file takes no lock, so other tabs can read it too.
export class Connector implements ConnectorInterface {
    private readonly connectorUtilities: ConnectorUtilities;
    private readonly toolConfigs;

    constructor(connectorUtilities: ConnectorUtilities, toolConfigs: ToolConfig[]) {
        this.connectorUtilities = connectorUtilities;
        this.toolConfigs = toolConfigs;
    }

    // ── Actions ──────────────────────────────────────────────────────────────────────────────────────────────────────

    async auditObjectContent(options: AuditObjectContentOptions, chunk: (recordCount: number, byteCount: number) => void): Promise<AuditObjectContentResult> {
        const signal = resolveRequestSignal(options);

        try {
            const requestStartedAt = performance.now();
            const tableResource = await findTableResource(options.path, signal); // The options already read the file as its resource says, because they come from its preview.
            const file = await openFile(options.path, signal);
            const requestWaitDuration = performance.now() - requestStartedAt; // Finding the resource and opening the file are waiting for data.
            return await auditObjectContentWithParser({
                completeStreamAudit: this.connectorUtilities.completeStreamAudit,
                constructColumnAuditor: this.connectorUtilities.constructColumnAuditor,
                declaredColumnConfigs: tableResource?.declaredColumnConfigs,
                onProgress: chunk,
                options,
                requestWaitDuration,
                signal,
                stream: streamBlob(file, signal),
                toolConfigs: this.toolConfigs
            });
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    async createFolder(options: CreateFolderOptions): Promise<void> {
        try {
            resolveRequestSignal(options).throwIfAborted();
            await establishFolder(options.path);
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    async dropFolder(options: DropFolderOptions): Promise<void> {
        try {
            resolveRequestSignal(options).throwIfAborted();
            const { folderPath, name } = splitPath(options.path);
            if (name === '') throw new ConnectorError("The files folder can't be dropped.", 'dpuse-connector-opfs.Connector.dropFolder.filesFolder');
            const folder = await findFolder(folderPath);
            const entry = folder == null ? undefined : await findEntry(folder, name);
            if (folder == null || entry?.kind !== 'directory') {
                throw new ConnectorError(`Folder '${options.path}' not found.`, 'dpuse-connector-opfs.Connector.dropFolder.notFound');
            }
            await folder.removeEntry(name, { recursive: true });
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // A file's own resource is dropped with it, so the resource is not left in the list as a file of its own.
    async dropObject(options: DropObjectOptions): Promise<void> {
        try {
            resolveRequestSignal(options).throwIfAborted();
            const { folderPath, name } = splitPath(options.path);
            const folder = await findFolder(folderPath);
            const entry = folder == null ? undefined : await findEntry(folder, name);
            if (folder == null || entry?.kind !== 'file') {
                throw new ConnectorError(`File '${options.path}' not found.`, 'dpuse-connector-opfs.Connector.dropObject.notFound');
            }
            const resourceName = await findOwnResourceName(folder, name);
            await folder.removeEntry(name);
            if (resourceName != null) await folder.removeEntry(resourceName);
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // The id 'listNodes' gives a file is its path, so finding the file is enough.
    async getObject(options: GetObjectOptions): Promise<GetObjectResult> {
        try {
            await openFile(options.id, resolveRequestSignal(options));
            return { path: options.id };
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    async getReadableStream(options: GetReadableStreamOptions): Promise<ReadableStream<Uint8Array>> {
        const signal = resolveRequestSignal(options);

        try {
            return streamBlob(await openFile(options.path, signal), signal);
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // Maps the structure of a whole nested file, such as JSON, so the user can choose the part read as the table.
    async indexObjectStructure(options: IndexObjectStructureOptions, chunk: (byteCount: number) => void): Promise<StructureIndex> {
        const signal = resolveRequestSignal(options);

        try {
            const file = await openFile(options.path, signal);
            return await indexObjectStructureWithParser({ onProgress: chunk, options, signal, stream: streamBlob(file, signal), toolConfigs: this.toolConfigs });
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // Lists the folders and files directly inside the folder, folders first and each by name, because the browser lists
    // them in no set order. A resource file describes the file beside it rather than being data, so it is left out and
    // that file is marked instead. A folder counts what it lists. A folder that does not exist lists nothing, as the
    // files folder does before the user adds a file.
    async listNodes(options: ListNodesOptions): Promise<ListNodesResult> {
        try {
            const folder = await findFolder(options.folderPath);
            const { listedEntries, describedFileStems } = selectListedEntries(folder == null ? [] : await readFolderEntries(folder));
            const connectionNodeConfigs = await Promise.all(
                listedEntries.map(async (entry) => {
                    if (entry.kind === 'file') {
                        const file = await entry.getFile();
                        return constructObjectNodeConfig(options.folderPath, file, describedFileStems.has(extractPathWithoutExtension(file.name) ?? file.name));
                    }
                    const childCount = selectListedEntries(await readFolderEntries(entry)).listedEntries.length;
                    return constructFolderNodeConfig(options.folderPath, entry.name, childCount);
                })
            );
            return { cursor: undefined, isMore: false, connectionNodeConfigs, totalCount: connectionNodeConfigs.length };
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // Lists one page of a part of a nested file, reading only the bytes the parser's locator names.
    async listObjectStructureEntries(options: ListObjectStructureEntriesOptions): Promise<ListStructureEntriesResult> {
        const signal = resolveRequestSignal(options);

        try {
            const file = await openFile(options.path, signal);
            const stream = streamBlob(file.slice(options.locator.startOffset, options.locator.endOffset), signal); // A locator's end is exclusive, as a slice's is. No end reads on to the end of the file.
            return await listObjectStructureEntriesWithParser({ options, signal, stream, toolConfigs: this.toolConfigs });
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // 'canReuseBytes' is not passed on, because the previewer holds no bytes of a blob. Reading the start of a file the
    // browser holds again costs no more than reading held bytes.
    async previewObject(options: PreviewObjectOptions): Promise<PreviewObjectResult> {
        const signal = resolveRequestSignal(options);

        try {
            const asAt = Date.now();
            const startedAt = performance.now();

            // A file's resource says how it is read, in place of the user's choices and of detection. A file without one is
            // read as the user chose, or as detected. Finding it and opening the file are waiting for data, and loading the
            // previewer is getting ready, so the first audit reports each in its own part.
            const tableResource = await findTableResource(options.path, signal);
            const declaredReadingConfig = tableResource?.declaredReadingConfig;
            const file = await openFile(options.path, signal);
            const sourceWaitDuration = performance.now() - startedAt;
            const filePreviewerTool = await loadTool<FilePreviewerInterface>(this.toolConfigs, 'file-previewer');
            const startDuration = performance.now() - startedAt - sourceWaitDuration;
            const filePreview = await filePreviewerTool.previewBlob(
                file,
                file.name,
                signal,
                options.chunkSize,
                options.mimeType,
                declaredReadingConfig?.encodingId ?? options.encodingId
            );
            return await buildPreviewObjectResult({
                asAt,
                declaredColumnConfigs: tableResource?.declaredColumnConfigs,
                declaredReadingConfig,
                filePreview,
                inferDataTypes: this.connectorUtilities.inferDataTypes,
                readingChoiceConfig: {
                    dataFormatId: options.dataFormatId,
                    encodingId: options.encodingId,
                    hasHeaders: undefined,
                    parserId: options.parserId,
                    structurePath: options.structurePath,
                    valueDelimiterId: options.valueDelimiterId // Replaced by the resource's delimiter, when it gives one.
                },
                sourceWaitDuration,
                startDuration,
                startedAt,
                toolConfigs: this.toolConfigs
            });
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // A file is moved where the browser can, and otherwise copied and the original removed. A folder is always copied,
    // because browsers differ on whether a folder can be moved. A file's own resource takes the new name too, so it stays
    // beside the file.
    async renameNode(options: RenameNodeOptions): Promise<RenameNodeResult> {
        try {
            resolveRequestSignal(options).throwIfAborted();
            if (!isValidName(options.name)) throw new ConnectorError(`'${options.name}' isn't a valid name.`, 'dpuse-connector-opfs.Connector.renameNode.invalidName');
            const { folderPath, name } = splitPath(options.path);
            const folder = await findFolder(folderPath);
            const entry = folder == null || name === '' ? undefined : await findEntry(folder, name);
            if (folder == null || entry == null) throw new ConnectorError(`'${options.path}' not found.`, 'dpuse-connector-opfs.Connector.renameNode.notFound');
            const path = `${folderPath}/${options.name}`;
            if (options.name === name) return { path };

            const resourceName = entry.kind === 'file' ? await findOwnResourceName(folder, name) : undefined;
            const newResourceName = buildResourceName(options.name);
            const resourceRename = resourceName == null || resourceName === newResourceName ? undefined : { name: resourceName, newName: newResourceName };
            if ((await findEntry(folder, options.name)) != null || (resourceRename != null && (await findEntry(folder, resourceRename.newName)) != null)) {
                throw constructNodeError('nameTaken', `'${path}' already exists.`, 'dpuse-connector-opfs.Connector.renameNode.nameTaken');
            }

            if (entry.kind === 'directory') {
                await renameFolder(folder, entry, options.name);
            } else {
                await renameFile(folder, entry, options.name);
                if (resourceRename != null) await renameFile(folder, await folder.getFileHandle(resourceRename.name), resourceRename.newName);
            }
            return { path };
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // Retrieves all records from the object node, with the tool that read its preview.
    async *retrieveRecords(options: RetrieveRecordsOptions): AsyncGenerator<RetrieveRecordsChunk, RetrieveRecordsSummary, undefined> {
        const signal = resolveRequestSignal(options);

        try {
            const requestStartedAt = performance.now();
            const file = await openFile(options.path, signal);
            const requestWaitDuration = performance.now() - requestStartedAt; // Opening the file is waiting for data.
            return yield* retrieveRecordsWithParser({ options, requestWaitDuration, signal, stream: streamBlob(file, signal), toolConfigs: this.toolConfigs });
        } catch (error) {
            throw normalizeToError(error);
        }
    }

    // The browser writes the bytes to a temporary file that takes the file's place only once all of them are written, so
    // a failed or aborted write leaves a file it was replacing as it was. A new file is removed again when its write fails.
    async writeObjectContent(options: WriteObjectContentOptions, content: Blob, chunk: (byteCount: number) => void): Promise<void> {
        const signal = resolveRequestSignal(options);

        try {
            signal.throwIfAborted();
            const { folderPath, name } = splitPath(options.path);
            const folder = await establishFolder(folderPath);
            const entry = await findEntry(folder, name);
            if (entry?.kind === 'directory' || (entry != null && !options.canReplace)) {
                throw constructNodeError('nameTaken', `'${options.path}' already exists.`, 'dpuse-connector-opfs.Connector.writeObjectContent.nameTaken');
            }
            const fileHandle = await folder.getFileHandle(name, { create: true });
            try {
                const countedBytes = new TransformStream<Uint8Array, Uint8Array>({
                    transform(bytes, controller) {
                        chunk(bytes.byteLength);
                        controller.enqueue(bytes);
                    }
                });
                const writable = await fileHandle.createWritable();
                await content.stream().pipeThrough(countedBytes).pipeTo(writable, { signal });
            } catch (error) {
                if (entry == null) await removeLeftoverEntry(folder, name);
                throw error;
            }
        } catch (error) {
            throw normalizeToError(error);
        }
    }
}

// ── Helpers ──────────────────────────────────────────────────────────────────────────────────────────────────────────

// The folder a path names below the files folder, or undefined when it does not exist.
async function findFolder(folderPath: string): Promise<FileSystemDirectoryHandle | undefined> {
    try {
        // eslint-disable-next-line n/no-unsupported-features/node-builtins -- The browser's 'navigator', not Node's.
        const rootFolder = await globalThis.navigator.storage.getDirectory();
        let folder = await rootFolder.getDirectoryHandle(FILES_FOLDER_NAME);
        for (const name of folderPath.split('/')) {
            if (name !== '') folder = await folder.getDirectoryHandle(name);
        }
        return folder;
    } catch (error) {
        if (isMissingEntryError(error)) return undefined;
        throw error;
    }
}

// The folder a path names below the files folder, made along with any folder above it that is missing.
async function establishFolder(folderPath: string): Promise<FileSystemDirectoryHandle> {
    // eslint-disable-next-line n/no-unsupported-features/node-builtins -- The browser's 'navigator', not Node's.
    const rootFolder = await globalThis.navigator.storage.getDirectory();
    let folder = await rootFolder.getDirectoryHandle(FILES_FOLDER_NAME, { create: true });
    let establishedPath = '';
    for (const name of folderPath.split('/')) {
        if (name === '') continue;
        establishedPath += `/${name}`;
        try {
            folder = await folder.getDirectoryHandle(name, { create: true });
        } catch (error) {
            if (!(error instanceof DOMException && error.name === 'TypeMismatchError')) throw error;
            throw constructNodeError('nameTaken', `A file already has the path '${establishedPath}'.`, 'dpuse-connector-opfs.establishFolder.nameTaken', { cause: error });
        }
    }
    return folder;
}

// The file or folder a folder holds by a name, or undefined when it holds neither.
async function findEntry(folder: FileSystemDirectoryHandle, name: string): Promise<FolderEntry | undefined> {
    try {
        return await folder.getFileHandle(name);
    } catch (error) {
        if (!isMissingEntryError(error)) throw error;
    }
    try {
        return await folder.getDirectoryHandle(name);
    } catch (error) {
        if (isMissingEntryError(error)) return undefined;
        throw error;
    }
}

// The file a path names, or undefined when it does not exist or is a folder.
async function findFile(path: string): Promise<File | undefined> {
    const { folderPath, name } = splitPath(path);
    const folder = await findFolder(folderPath);
    if (folder == null) return undefined;
    try {
        const fileHandle = await folder.getFileHandle(name);
        return await fileHandle.getFile();
    } catch (error) {
        if (isMissingEntryError(error)) return undefined;
        throw error;
    }
}

// Opening a file cannot be stopped part-way, so the signal is checked once it is open.
async function openFile(path: string, signal: AbortSignal): Promise<File> {
    const file = await findFile(path);
    signal.throwIfAborted();
    if (file == null) throw new ConnectorError(`File '${path}' not found.`, 'dpuse-connector-opfs.openFile.notFound');
    return file;
}

// The Data Resource beside a file, read for how the file is read and the columns it holds.
// TODO: Also read a folder's 'datapackage.json', as the file store emulator's 'findTableResource' describes.
async function findTableResource(path: string, signal: AbortSignal): Promise<TableResource | undefined> {
    const resourceFile = await findFile(`${extractPathWithoutExtension(path) ?? path}${RESOURCE_FILE_SUFFIX}`);
    signal.throwIfAborted();
    return resourceFile == null ? undefined : readTableSchema(JSON.parse(await resourceFile.text()) as Parameters<typeof readTableSchema>[0]); // Checked by 'readTableSchema', which rejects a resource without a valid schema.
}

// Streams a blob, and stops the stream when the signal is aborted, as a fetched body stops with its request.
function streamBlob(blob: Blob, signal: AbortSignal): ReadableStream<Uint8Array> {
    return blob.stream().pipeThrough(new TransformStream<Uint8Array, Uint8Array>(), { signal });
}

// The resource beside a file, when no other file shares it. Files with the same name and different extensions share one
// resource, which stays with those that are left.
async function findOwnResourceName(folder: FileSystemDirectoryHandle, fileName: string): Promise<string | undefined> {
    if (fileName.endsWith(RESOURCE_FILE_SUFFIX)) return undefined;
    const resourceName = buildResourceName(fileName);
    const stem = extractPathWithoutExtension(fileName) ?? fileName;
    const entries = await readFolderEntries(folder);
    const hasResource = entries.some((entry) => entry.kind === 'file' && entry.name === resourceName);
    const isShared = entries.some(
        (entry) =>
            entry.kind === 'file' && entry.name !== fileName && !entry.name.endsWith(RESOURCE_FILE_SUFFIX) && (extractPathWithoutExtension(entry.name) ?? entry.name) === stem
    );
    return hasResource && !isShared ? resourceName : undefined;
}

async function renameFile(folder: FileSystemDirectoryHandle, fileHandle: MovableFileHandle, name: string): Promise<void> {
    if (fileHandle.move == null) {
        await copyFile(await fileHandle.getFile(), folder, name);
        await folder.removeEntry(fileHandle.name);
    } else {
        await fileHandle.move(name);
    }
}

// A copy that fails part-way is removed, so only the original is left.
async function renameFolder(folder: FileSystemDirectoryHandle, sourceFolder: FileSystemDirectoryHandle, name: string): Promise<void> {
    try {
        await copyFolder(sourceFolder, folder, name);
    } catch (error) {
        await removeLeftoverEntry(folder, name);
        throw error;
    }
    await folder.removeEntry(sourceFolder.name, { recursive: true });
}

async function copyFolder(sourceFolder: FileSystemDirectoryHandle, folder: FileSystemDirectoryHandle, name: string): Promise<void> {
    const targetFolder = await folder.getDirectoryHandle(name, { create: true });
    const entries = await readFolderEntries(sourceFolder);
    for (const entry of entries) {
        await (entry.kind === 'file' ? copyFile(await entry.getFile(), targetFolder, entry.name) : copyFolder(entry, targetFolder, entry.name));
    }
}

async function copyFile(file: File, folder: FileSystemDirectoryHandle, name: string): Promise<void> {
    const fileHandle = await folder.getFileHandle(name, { create: true });
    try {
        await file.stream().pipeTo(await fileHandle.createWritable());
    } catch (error) {
        await removeLeftoverEntry(folder, name);
        throw error;
    }
}

// Clears what a failed copy or write left behind. The failure that caused it is the one reported, not one from clearing.
async function removeLeftoverEntry(folder: FileSystemDirectoryHandle, name: string): Promise<void> {
    try {
        await folder.removeEntry(name, { recursive: true });
    } catch {
        // Nothing more can be done, and the original failure says what went wrong.
    }
}

async function readFolderEntries(folder: FileSystemDirectoryHandle): Promise<FolderEntry[]> {
    return Array.fromAsync(folder.values());
}

// The browser says a name is missing with 'NotFoundError', and that it names a folder where a file was asked for, or a
// file where a folder was, with 'TypeMismatchError'.
function isMissingEntryError(error: unknown): boolean {
    return error instanceof DOMException && (error.name === 'NotFoundError' || error.name === 'TypeMismatchError');
}

// The entries a folder lists, folders first and each by name: every folder and file, apart from a resource file that sits
// beside the file it describes. A resource with no such file is listed, so it can still be found. Also returns the
// names, without extension, of the files that have a resource.
function selectListedEntries(entries: FolderEntry[]): { describedFileStems: Set<string>; listedEntries: FolderEntry[] } {
    const isResourceEntry = (entry: FolderEntry): boolean => entry.kind === 'file' && entry.name.endsWith(RESOURCE_FILE_SUFFIX);
    const fileStems = new Set(entries.filter((entry) => entry.kind === 'file' && !isResourceEntry(entry)).map((entry) => extractPathWithoutExtension(entry.name) ?? entry.name));
    const describedFileStems = new Set(
        entries
            .filter((entry) => isResourceEntry(entry))
            .map((entry) => entry.name.slice(0, -RESOURCE_FILE_SUFFIX.length))
            .filter((stem) => fileStems.has(stem))
    );
    const listedEntries = entries
        .filter((entry) => !isResourceEntry(entry) || !describedFileStems.has(entry.name.slice(0, -RESOURCE_FILE_SUFFIX.length)))
        .toSorted((left, right) => (left.kind === right.kind ? left.name.localeCompare(right.name) : left.kind === 'directory' ? -1 : 1));
    return { describedFileStems, listedEntries };
}

// A path's folder and name: '/sales/2026.csv' is in '/sales' and named '2026.csv'.
function splitPath(path: string): { folderPath: string; name: string } {
    const separatorIndex = path.lastIndexOf('/');
    return { folderPath: path.slice(0, Math.max(separatorIndex, 0)), name: path.slice(separatorIndex + 1) };
}

// A name is one part of a path, so it cannot hold a separator or name a folder by '.' or '..'.
function isValidName(name: string): boolean {
    return name !== '' && name !== '.' && name !== '..' && !/[/\\]/u.test(name);
}

function buildResourceName(fileName: string): string {
    return `${extractPathWithoutExtension(fileName) ?? fileName}${RESOURCE_FILE_SUFFIX}`;
}

function constructFolderNodeConfig(folderPath: string, name: string, childCount: number): ConnectionNodeConfig {
    return {
        childCount,
        description: '',
        extension: undefined,
        folderPath,
        icon: null,
        iconDark: null,
        id: `${folderPath}/${name}`,
        label: name,
        lastModifiedAt: undefined,
        mimeType: undefined,
        name,
        size: undefined,
        typeId: 'folder'
    };
}

function constructObjectNodeConfig(folderPath: string, file: File, hasResource: boolean): ConnectionNodeConfig {
    return {
        childCount: undefined,
        description: '',
        extension: extractExtensionFromPath(file.name),
        folderPath,
        icon: hasResource ? DESCRIBED_FILE_ICON : null,
        iconDark: hasResource ? DESCRIBED_FILE_ICON_DARK : null,
        id: `${folderPath}/${file.name}`,
        label: file.name,
        lastModifiedAt: file.lastModified,
        mimeType: file.type === '' ? undefined : file.type, // A browser may give no type for a file in its private file system.
        name: extractPathWithoutExtension(file.name) ?? '',
        size: file.size,
        typeId: 'object'
    };
}

// Lucide's 'file-check' icon, at the stroke width the app draws its own file icon with.
function buildDescribedFileIcon(fileColor: string, tickColor: string): string {
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><g stroke="${fileColor}"><path d="M6 22a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h8a2.4 2.4 0 0 1 1.704.706l3.588 3.588A2.4 2.4 0 0 1 20 8v12a2 2 0 0 1-2 2z"/><path d="M14 2v5a1 1 0 0 0 1 1h5"/></g><path stroke="${tickColor}" d="m9 15 2 2 4-4"/></svg>`;
}
