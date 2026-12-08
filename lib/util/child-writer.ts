/*
 * Copyright 2023 balena.io
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * This file handles the writer process.
 */

import type {
	OnProgressFunction,
	OnFailFunction,
	MultiDestinationProgress,
} from 'etcher-sdk/build/multi-write';
import {
	decompressThenFlash,
	DECOMPRESSED_IMAGE_PREFIX,
} from 'etcher-sdk/build/multi-write';

import { totalmem } from 'os';

import { cleanupTmpFiles } from 'etcher-sdk/build/tmp';
import { clean as diskpartClean } from 'etcher-sdk/build/diskpart';
import { getUnmountDisk } from 'etcher-sdk/build/lazy';

import type { SourceDestination } from 'etcher-sdk/build/source-destination';
import { File, Http, BlockDevice } from 'etcher-sdk/build/source-destination';

import type { WriteResult, FlashError, WriteOptions } from './types/types';

import { isJson } from '../shared/utils';
import { toJSON } from '../shared/errors';
import axios from 'axios';
import { omit } from 'lodash';
import { emitLog, emitState, emitFail } from './api';

async function write(options: WriteOptions) {
	/**
	 * @summary Failure handler (non-fatal errors)
	 * @param {SourceDestination} destination - destination
	 * @param {Error} error - error
	 */
	const onFail = (destination: SourceDestination, error: Error) => {
		emitFail({
			// TODO: device should be destination

			// @ts-ignore (destination.drive is private)
			device: destination.drive,
			error: toJSON(error),
		});
	};

	/**
	 * @summary Progress handler
	 * @param {Object} state - progress state
	 * @example
	 * writer.on('progress', onProgress)
	 */
	const onProgress = (state: MultiDestinationProgress) => {
		emitState(state);
	};

	// Write the image to the destinations
	const destinations = options.destinations.map((d) => d.device);
	const imagePath = options.image.path;
	emitLog(`Image: ${imagePath}`);
	emitLog(`Devices: ${destinations.join(', ')}`);
	emitLog(`Auto blockmapping: ${options.autoBlockmapping}`);
	emitLog(`Decompress first: ${options.decompressFirst}`);
	emitLog(`Flash sequentially: ${!!options.flashSequentially}`);
	emitLog(`Validate write on success: ${options.validateWriteOnSuccess ?? true}`);
	const sequential = Boolean(
		options.flashSequentially && options.destinations.length > 1,
	);
	const dests = options.destinations.map((destination) => {
		return new BlockDevice({
			drive: destination,
			// In sequential mode, defer unmounting until all drives finish:
			// on Windows, ejecting drive 1 mid-run (especially on a multi-slot
			// card reader or USB hub) can detach or renumber later drives before
			// they are flashed.
			unmountOnSuccess: !sequential,
			write: true,
			direct: true,
			// On Windows in sequential mode, writeSequentially cleans all drives
			// up front (matching parallel mode) before any drive is written.
			keepOriginal: sequential && process.platform === 'win32',
		});
	});
	const { SourceType } = options;
	// A fresh source for every flash pass: a sequential run opens it once per drive
	const makeSource = (): SourceDestination => {
		if (options.image.drive) {
			return new BlockDevice({
				drive: options.image.drive,
				direct: !options.autoBlockmapping,
			});
		}
		if (SourceType === File.name) {
			return new File({
				path: imagePath,
			});
		}
		const decodedImagePath = decodeURIComponent(imagePath);
		if (isJson(decodedImagePath)) {
			const imagePathObject = JSON.parse(decodedImagePath);
			return new Http({
				url: imagePathObject.url,
				avoidRandomAccess: true,
				axiosInstance: axios.create(omit(imagePathObject, ['url'])),
				auth: options.image.auth,
			});
		}
		return new Http({
			url: imagePath,
			avoidRandomAccess: true,
			auth: options.image.auth,
		});
	};
	const writeOptions = {
		verify: options.validateWriteOnSuccess ?? true,
		autoBlockmapping: options.autoBlockmapping,
		decompressFirst: options.decompressFirst,
		onFail,
	};
	try {
		if (sequential) {
			return await writeSequentially({
				...writeOptions,
				makeSource,
				destinations: dests,
				onProgress,
			});
		}
		return await writeAndValidate({
			...writeOptions,
			source: makeSource(),
			destinations: dests,
			onProgress,
		});
	} catch (error: any) {
		return { errors: [error] };
	}
}

/**
 * @summary writes the source to the destinations one drive at a time
 * @description For several drives behind one USB hub: each drive gets the
 * hub's full bandwidth and power in turn. A drive that fails does not stop
 * the drives after it. Progress is that of the drive being written, with
 * `active` and `failed` counted over the whole run.
 */
async function writeSequentially({
	makeSource,
	destinations,
	onProgress,
	...rest
}: {
	makeSource: () => SourceDestination;
	destinations: BlockDevice[];
	verify: boolean;
	autoBlockmapping: boolean;
	decompressFirst: boolean;
	onProgress: OnProgressFunction;
	onFail: OnFailFunction;
}): Promise<WriteResult> {
	const total: WriteResult = {
		bytesWritten: 0,
		devices: { failed: 0, successful: 0 },
		errors: [],
	};
	const readyDestinations: BlockDevice[] = [];
	if (process.platform === 'win32') {
		for (const destination of destinations) {
			emitLog(`Sequential flash: cleaning ${destination.device}`);
			try {
				await diskpartClean(destination.device);
				readyDestinations.push(destination);
			} catch (error: any) {
				rest.onFail(destination, error);
				const err = error as FlashError;
				err.device = destination.device;
				err.description = destination.description;
				total.devices!.failed += 1;
				total.errors.push(err);
			}
		}
	} else {
		readyDestinations.push(...destinations);
	}
	const successfulDests: BlockDevice[] = [];
	for (const [index, destination] of readyDestinations.entries()) {
		emitLog(
			`Sequential flash: drive ${index + 1} of ${readyDestinations.length} (${destination.device})`,
		);
		const remaining = readyDestinations.length - index - 1;
		const failedBefore = total.devices!.failed;
		try {
			const result = await writeAndValidate({
				...rest,
				source: makeSource(),
				destinations: [destination],
				onProgress: (state: MultiDestinationProgress) =>
					onProgress({
						...state,
						active: state.active + remaining,
						failed: state.failed + failedBefore,
					}),
			});
			total.bytesWritten! += result.bytesWritten ?? 0;
			total.devices!.failed += result.devices?.failed ?? 0;
			total.devices!.successful += result.devices?.successful ?? 0;
			total.errors.push(...result.errors);
			total.sourceMetadata ??= result.sourceMetadata;
			if ((result.devices?.successful ?? 0) > 0) {
				successfulDests.push(destination);
			}
		} catch (error: any) {
			rest.onFail(destination, error);
			const err = error as FlashError;
			err.device = destination.device;
			err.description = destination.description;
			total.devices!.failed += 1;
			total.errors.push(err);
		}
	}
	if (successfulDests.length > 0) {
		await new Promise((resolve) => setTimeout(resolve, 2000));
		const unmountDisk = getUnmountDisk();
		for (const destination of successfulDests) {
			try {
				await unmountDisk(destination.device);
			} catch (error: any) {
				emitLog(
					`Failed to unmount ${destination.device}: ${error?.message ?? error}`,
				);
			}
		}
	}
	return total;
}

/** @summary clean up tmp files */
export async function cleanup(until: number) {
	await cleanupTmpFiles(until, DECOMPRESSED_IMAGE_PREFIX);
}

/**
 * @summary writes the source to the destinations and validates the writes
 * @param {SourceDestination} source - source
 * @param {SourceDestination[]} destinations - destinations
 * @param {Boolean} verify - whether to validate the writes or not
 * @param {Boolean} autoBlockmapping - whether to trim ext partitions before writing
 * @param {Function} onProgress - function to call on progress
 * @param {Function} onFail - function to call on fail
 * @returns {Promise<{ bytesWritten, devices, errors }>}
 */
async function writeAndValidate({
	source,
	destinations,
	verify,
	autoBlockmapping,
	decompressFirst,
	onProgress,
	onFail,
}: {
	source: SourceDestination;
	destinations: BlockDevice[];
	verify: boolean;
	autoBlockmapping: boolean;
	decompressFirst: boolean;
	onProgress: OnProgressFunction;
	onFail: OnFailFunction;
}): Promise<WriteResult> {
	const { sourceMetadata, failures, bytesWritten } = await decompressThenFlash({
		source,
		destinations,
		onFail,
		onProgress,
		verify,
		trim: autoBlockmapping,
		numBuffers: Math.min(
			2 + (destinations.length - 1) * 32,
			256,
			Math.floor(totalmem() / 1024 ** 2 / 8),
		),
		decompressFirst,
	});
	const result: WriteResult = {
		bytesWritten,
		devices: {
			failed: failures.size,
			successful: destinations.length - failures.size,
		},
		errors: [],
		sourceMetadata,
	};
	for (const [destination, error] of failures) {
		const err = error as FlashError;
		const drive = destination as BlockDevice;
		err.device = drive.device;
		err.description = drive.description;
		result.errors.push(err);
	}
	return result;
}

export { write };
