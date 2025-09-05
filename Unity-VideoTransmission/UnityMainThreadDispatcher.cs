using UnityEngine;
using System;
using System.Collections.Generic; // Required for Queue<T>

/// <summary>
/// A thread-safe class which holds a queue of Actions to execute on the next Update() method.
/// It can be used to make calls to the main thread for things such as UI Manipulation in Unity.
/// It was developed for use in Coroutines running in the background via Thread ThreadPool.
/// It is also used for WebRTC callbacks which are not on the main thread.
/// 
/// To use it, create an empty GameObject in your scene and attach this script to it.
/// Then, from any other thread, you can call:
///   UnityMainThreadDispatcher.Instance().Enqueue(() => {
///       // Your Unity API code here (e.g., update UI)
///   });
/// </summary>
public class UnityMainThreadDispatcher : MonoBehaviour
{
    private static readonly Queue<Action> _executionQueue = new Queue<Action>();
    private static readonly object _queueLock = new object(); // Lock for thread-safe access to the queue

    private static UnityMainThreadDispatcher _instance = null;
    private static readonly object _instanceLock = new object(); // Lock for thread-safe singleton creation

    /// <summary>
    /// Gets the singleton instance of the UnityMainThreadDispatcher.
    /// If an instance does not exist, it will be created and added to a new GameObject.
    /// </summary>
    public static UnityMainThreadDispatcher Instance()
    {
        if (!Application.isPlaying)
        {
            // If not playing, and called from an editor script, it might not be appropriate to create.
            // However, for runtime, we ensure it exists.
            // Debug.LogWarning("UnityMainThreadDispatcher.Instance() called while not playing. Returning null or potentially creating an instance.");
            // Depending on use case, you might return null or throw an exception here if called from editor scripts.
        }

        if (_instance == null)
        {
            lock (_instanceLock)
            {
                if (_instance == null) // Double-check locking
                {
                    _instance = FindObjectOfType<UnityMainThreadDispatcher>();
                    if (_instance == null) // If not found in scene, create it
                    {
                        var dispatcherObject = new GameObject("UnityMainThreadDispatcher_GlobalInstance");
                        _instance = dispatcherObject.AddComponent<UnityMainThreadDispatcher>();
                        // DontDestroyOnLoad is important if you change scenes and still need the dispatcher
                        if (Application.isPlaying) // Only call DontDestroyOnLoad if the game is actually playing
                        {
                            DontDestroyOnLoad(dispatcherObject);
                        }
                        Debug.Log("[UnityMainThreadDispatcher] Instance created and marked DontDestroyOnLoad.");
                    }
                }
            }
        }
        return _instance;
    }

    /// <summary>
    /// Enqueues an action to be executed on the main Unity thread.
    /// </summary>
    /// <param name="action">The action to execute.</param>
    public void Enqueue(Action action)
    {
        if (action == null)
        {
            Debug.LogWarning("[UnityMainThreadDispatcher] Null action enqueued. Ignoring.");
            return;
        }
        lock (_queueLock)
        {
            _executionQueue.Enqueue(action);
        }
    }

    /// <summary>
    /// Unity's Update method, called every frame on the main thread.
    /// Executes actions from the queue.
    /// </summary>
    void Update()
    {
        // Dequeue and execute all actions accumulated in the queue
        // This is done in Update() which is guaranteed to be on the main thread.
        lock (_queueLock)
        {
            while (_executionQueue.Count > 0)
            {
                Action actionToExecute = null;
                try
                {
                    actionToExecute = _executionQueue.Dequeue();
                    actionToExecute?.Invoke(); // Invoke the action if not null
                }
                catch (Exception e)
                {
                    Debug.LogError($"[UnityMainThreadDispatcher] Error executing action from queue: {e.Message}\nAction: {actionToExecute?.Method.Name}\nStackTrace: {e.StackTrace}");
                }
            }
        }
    }
    
    /// <summary>
    /// Called when the MonoBehaviour will be destroyed.
    /// </summary>
    void OnDestroy()
    {
        // Clear the static instance if this GameObject is destroyed,
        // so a new one can be created if needed later.
        lock (_instanceLock)
        {
            if (_instance == this) // Check if this is the singleton instance
            {
                _instance = null;
                Debug.Log("[UnityMainThreadDispatcher] Instance destroyed.");
            }
        }
        // Clear any pending actions on destroy to prevent memory leaks or issues
        lock(_queueLock) {
            if (_executionQueue.Count > 0) {
                Debug.LogWarning($"[UnityMainThreadDispatcher] Destroying with {_executionQueue.Count} pending actions in queue. Clearing queue.");
                _executionQueue.Clear();
            }
        }
    }

    /// <summary>
    /// Called when the application quits.
    /// </summary>
    void OnApplicationQuit()
    {
        // Ensure all actions are cleared when the application quits.
        lock (_queueLock)
        {
            if (_executionQueue.Count > 0)
            {
                Debug.LogWarning($"[UnityMainThreadDispatcher] Application quitting with {_executionQueue.Count} pending actions. Clearing queue.");
                _executionQueue.Clear();
            }
        }
        lock (_instanceLock) // Also clear the static instance on application quit
        {
            if (_instance == this) _instance = null;
        }
        Debug.Log("[UnityMainThreadDispatcher] OnApplicationQuit: Cleaned up.");
    }
}