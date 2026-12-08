/** This function will :
 * 	- start the ipc server (api)
 *  - spawn the child process (privileged or not)
 *  - wait for the child process to connect to the api
 *  - return a promise that will resolve with the emit function for the api
 *
 * //TODO:
 *  - this should be refactored to reverse the control flow:
 *    - the child process should be the server
 *    - this should be the client
 *  - replace the current node-ipc api with a websocket api
 *  - centralise the api for both the writer and the scanner instead of having two instances running
 */

import WebSocket from 'ws'; // (no types for wrapper, this is expected)
import { spawn, exec } from 'child_process';
import * as os from 'os';
import * as fs from 'fs';
import * as path from 'path';
import * as stream from 'stream';
import * as packageJSON from '../../../../package.json';
import * as permissions from '../../../shared/permissions';
import * as errors from '../../../shared/errors';

const THREADS_PER_CPU = 16;
const connectionRetryDelay = 1000;
const connectionRetryAttempts = 10;

// Path of the etcher-util copy made for this session (AppImage only)
let appImageUtilCopy: Promise<string> | undefined;

function inAppImage(): boolean {
	return (
		os.platform() === 'linux' &&
		process.env.APPIMAGE !== undefined &&
		process.env.APPDIR !== undefined
	);
}

/**
 * @summary Copy etcher-util out of the AppImage's FUSE mount, once per session
 * @description Files in the mount can only be read by the user that mounted
 * the AppImage, so root (the elevated writer) cannot run etcher-util from
 * there. etcher-util is a self-contained pkg binary, so a copy in a private
 * temp directory runs as root. It is copied in the background when the app
 * starts, so it is ready before the user flashes.
 */
function appImageUtilPath(utilPath: string): Promise<string> {
	if (appImageUtilCopy === undefined) {
		appImageUtilCopy = (async () => {
			const dir = await fs.promises.mkdtemp(
				path.join(os.tmpdir(), 'etcher-util-'),
			);
			process.once('exit', () => {
				fs.rmSync(dir, { recursive: true, force: true });
			});
			const copy = path.join(dir, path.basename(utilPath));
			// not fs.copyFile: from the AppImage's FUSE mount it took ~30 s for
			// this binary; streaming with large reads takes under a second
			await stream.promises.pipeline(
				fs.createReadStream(utilPath, { highWaterMark: 4 * 1024 * 1024 }),
				fs.createWriteStream(copy, { mode: 0o755 }),
			);
			return copy;
		})();
		// let a failed copy be retried on the next spawn
		appImageUtilCopy.catch(() => {
			appImageUtilCopy = undefined;
		});
	}
	return appImageUtilCopy;
}

async function writerArgv(withPrivileges: boolean): Promise<string[]> {
	const entryPoint = await window.etcher.getEtcherUtilPath();
	if (inAppImage()) {
		if (withPrivileges) {
			return [await appImageUtilPath(entryPoint)];
		}
		// the user that mounted the AppImage can run etcher-util in place;
		// meanwhile prepare the copy the privileged writer will need
		setTimeout(() => {
			appImageUtilPath(entryPoint).catch((error) => {
				console.error('Copying etcher-util out of the AppImage failed', error);
			});
		}, 0);
	}
	return [entryPoint];
}

async function spawnChild(
	withPrivileges: boolean,
	etcherServerId: string,
	etcherServerAddress: string,
	etcherServerPort: string,
) {
	const argv = await writerArgv(withPrivileges);
	const env: any = {
		ETCHER_SERVER_ADDRESS: etcherServerAddress,
		ETCHER_SERVER_ID: etcherServerId,
		ETCHER_SERVER_PORT: etcherServerPort,
		UV_THREADPOOL_SIZE: (os.cpus().length * THREADS_PER_CPU).toString(),
		// This environment variable prevents the AppImages
		// desktop integration script from presenting the
		// "installation" dialog
		SKIP: '1',
		...(process.platform === 'win32' ? {} : process.env),
	};

	if (withPrivileges) {
		console.log('... with privileges ...');
		return permissions.elevateCommand(argv, {
			applicationName: packageJSON.displayName,
			env,
		});
	} else {
		if (process.platform === 'win32') {
			// we need to ensure we reset the env as a previous elevation process might have kept them in a wrong state
			const envCommand = [];
			for (const key in env) {
				if (Object.prototype.hasOwnProperty.call(env, key)) {
					envCommand.push(`set ${key}=${env[key]}`);
				}
			}
			await exec(envCommand.join(' && '));
		}
		const spawned = await spawn(argv[0], argv.slice(1), {
			env,
		});
		return { cancelled: false, spawned };
	}
}

type ChildApi = {
	emit: (type: string, payload: any) => void;
	registerHandler: (event: string, handler: any) => void;
	failed: boolean;
};

async function connectToChildProcess(
	etcherServerAddress: string,
	etcherServerPort: string,
	etcherServerId: string,
): Promise<ChildApi | { failed: boolean }> {
	return new Promise((resolve, reject) => {
		// TODO: default to IPC connections https://github.com/websockets/ws/blob/master/doc/ws.md#ipc-connections
		// TODO: use the path as cheap authentication

		console.log(etcherServerId);

		const url = `ws://${etcherServerAddress}:${etcherServerPort}`;

		const ws = new WebSocket(url);

		let heartbeat: any;

		const startHeartbeat = (emit: any) => {
			console.log('start heartbeat');
			heartbeat = setInterval(() => {
				emit('heartbeat', {});
			}, 1000);
		};

		const stopHeartbeat = () => {
			console.log('stop heartbeat');
			clearInterval(heartbeat);
		};

		ws.on('error', (error: any) => {
			if (error.code === 'ECONNREFUSED') {
				resolve({
					failed: true,
				});
			} else {
				stopHeartbeat();
				reject({
					failed: true,
				});
			}
		});

		ws.on('open', () => {
			const emit = (type: string, payload: any) => {
				ws.send(JSON.stringify({ type, payload }));
			};

			emit('ready', {});

			// parse and route messages
			const messagesHandler: any = {
				log: (message: any) => {
					console.log(`CHILD LOG: ${message}`);
				},

				error: (error: any) => {
					const errorObject = errors.fromJSON(error);
					console.error('CHILD ERROR', errorObject);
					stopHeartbeat();
				},

				// once api is ready (means child process is connected) we pass the emit function to the caller
				ready: () => {
					console.log('CHILD READY');

					startHeartbeat(emit);

					resolve({
						failed: false,
						emit,
						registerHandler,
					});
				},
			};

			ws.on('message', (jsonData: any) => {
				const data = JSON.parse(jsonData);
				const message = messagesHandler[data.type];
				if (message) {
					message(data.payload);
				} else {
					throw new Error(`Unknown message type: ${data.type}`);
				}
			});

			ws.on('close', () => {
				stopHeartbeat();
				messagesHandler.close?.();
			});

			// api to register more handlers with callbacks
			const registerHandler = (event: string, handler: any) => {
				messagesHandler[event] = handler;
			};
		});
	});
}

async function spawnChildAndConnect({
	withPrivileges,
}: {
	withPrivileges: boolean;
}): Promise<ChildApi> {
	const etcherServerAddress = process.env.ETCHER_SERVER_ADDRESS ?? '127.0.0.1'; // localhost
	const etcherServerPort =
		process.env.ETCHER_SERVER_PORT ?? withPrivileges ? '3435' : '3434';
	const etcherServerId =
		process.env.ETCHER_SERVER_ID ??
		`etcher-${Math.random().toString(36).substring(7)}`;

	console.log(
		`Starting ${
			withPrivileges ? 'priviledged' : 'unpriviledged'
		} flasher sidecar on port ${etcherServerPort}`,
	);

	// spawn the child process, which will act as the ws server
	// ETCHER_NO_SPAWN_UTIL can be set to launch a GUI only version of etcher, in that case you'll probably want to set other ENV to match your setup
	if (!process.env.ETCHER_NO_SPAWN_UTIL) {
		try {
			const result = await spawnChild(
				withPrivileges,
				etcherServerId,
				etcherServerAddress,
				etcherServerPort,
			);
			if (result.cancelled) {
				throw new Error('Starting flasher sidecar process was cancelled');
			}
		} catch (error) {
			console.error('Error starting flasher sidecar process', error);
			throw new Error('Error starting flasher sidecar process');
		}
	}

	// try to connect to the ws server, retrying if necessary, until the connection is established
	try {
		let retry = 0;
		while (retry < connectionRetryAttempts) {
			const { emit, registerHandler, failed } = await connectToChildProcess(
				etcherServerAddress,
				etcherServerPort,
				etcherServerId,
			);
			if (failed) {
				retry++;
				console.log(
					`Connection to sidecar flasher process attempt ${retry} / ${connectionRetryAttempts} failed; retrying in ${connectionRetryDelay}ms...`,
				);
				await new Promise((resolve) =>
					setTimeout(resolve, connectionRetryDelay),
				);
				continue;
			}
			return { failed, emit, registerHandler };
		}
		// TODO: raised an error to the user if we reach this point
		throw new Error('Connection to sidecar flasher process timed out');
	} catch (error) {
		console.error('Error connecting to sidecar flasher process process', error);
		throw new Error('Connection to sidecar flasher process failed');
	}
}

export { spawnChildAndConnect };
