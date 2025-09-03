import { IExecutor } from './Executor'
import ITask from './Task'

export default async function run(executor: IExecutor, queue: AsyncIterable<ITask>, maxThreads = 0) {
	const pendingTasks: ITask[] = []
	const lockedTargetIds = new Set<number>()
	const activeTasks: Set<Promise<void>> = new Set()

	const getQueueLength = (queue: AsyncIterable<any>): number => {
		return JSON.parse(JSON.stringify(queue)).q.length
	}

	const resultGetQueueLength = getQueueLength(queue)
	const isFixedQueue = resultGetQueueLength !== 0
	const itemsCount = isFixedQueue ? resultGetQueueLength : getQueueLength(queue)

	const loadNextTasks = async (limit = Infinity) => {
		let count = 0
		for await (const item of queue) {
			pendingTasks.push(item)
			if (++count >= limit) break
		}
	}

	await loadNextTasks(isFixedQueue ? Infinity : maxThreads)

	while (pendingTasks.length > 0) {
		let taskIndex = 0

		while (pendingTasks.length > taskIndex) {
			const task = pendingTasks[taskIndex]

			if (activeTasks.size >= maxThreads && maxThreads > 0) {
				break
			}

			if (lockedTargetIds.has(task.targetId)) {
				taskIndex++
				continue
			}

			pendingTasks.splice(taskIndex, 1)
			lockedTargetIds.add(task.targetId)

			const taskPromise = executor.executeTask(task).then(async () => {
				lockedTargetIds.delete(task.targetId)
				activeTasks.delete(taskPromise)

				if (isFixedQueue && itemsCount !== getQueueLength(queue)) {
					await loadNextTasks()
				} else if (!isFixedQueue) {
					await loadNextTasks(1)
				}
			})

			activeTasks.add(taskPromise)
		}

		await Promise.race(activeTasks)
	}

	await Promise.all(activeTasks)
}



// function sostavChisla(arr, chislo) {
// 	const result = []
// 	console.log('arr: ', arr)

// 	function getNewCombo(start, target, combo) {
// 		if (target === 0) {
// 			console.log('combo ', combo)
// 			result.push([...combo])
// 			return
// 		}
// 		for (let i = start; i < arr.length; i++) {
// 			if (arr[i] <= target) {
// 				// <= вместо <
// 				console.log('arr[i]', arr[i])
// 				combo.push(arr[i])
// 				getNewCombo(i + 1, target - arr[i], combo)
// 				combo.pop()
// 			}
// 		}
// 	}

// 	getNewCombo(0, chislo, [])
// 	console.log('result: ', result)
// 	return result
// }


