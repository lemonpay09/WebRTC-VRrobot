// [FINAL CORRECTED] WebRTC_Global_Initializer.cs
// The OnApplicationQuit method has been completely removed, as there is no public
// static method to dispose the WebRTC library in this version.
// The library is expected to handle its own cleanup automatically.

using UnityEngine;
using Unity.WebRTC;

public class WebRTC_Global_Initializer : MonoBehaviour
{
    private void Awake()
    {
        // This is the only code needed for global setup.
        // It runs once and prepares the WebRTC environment.

        Debug.Log("[WebRTC-Global] Initializer Awake()...");

        // Start the WebRTC update coroutine. This is essential for the library to function.
        StartCoroutine(WebRTC.Update());
        Debug.Log("[WebRTC-Global] WebRTC.Update() coroutine started.");

        // Configure native logging for debugging purposes.
        WebRTC.ConfigureNativeLogging(true, NativeLoggingSeverity.Verbose);
        Debug.Log("[WebRTC-Global] WebRTC Native Logging configured to Verbose.");
    }
}