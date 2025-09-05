// [FINAL DEBUG & FIX] WebRTCReceiver.cs
// Adds crucial logging to diagnose the OnVideoReceived event.
// Adds an optional delay to prevent a potential race condition in the native library.

using UnityEngine;
using UnityEngine.UI;
using Unity.WebRTC;
using System.Collections;
using System;
using System.Text;
using System.Net.WebSockets;
using System.Threading;
using System.Threading.Tasks;

[System.Serializable]
public class SignalingMessage
{
    public string type;
    public string sdp;
    public CandidateData_Serializable candidate;
    public string from_id;
    public string sender_id;
    public string id;
    public string description;
    public string eye;
}

[System.Serializable]
public class CandidateData_Serializable
{
    public string candidate;
    public int sdpMLineIndex;
    public string sdpMid;
}


public class WebRTCReceiver : MonoBehaviour
{
    [Header("Signaling Configuration")]
    public string signalingServerUrl = "ws://192.168.1.39:8080/ws_left";
    [Tooltip("Identifier for this stream ('left' or 'right').")]
    public string eyeIdentifier = "left";
    [Tooltip("Delay in seconds before this instance starts. Use a small value (e.g., 0.5) for the second stream to avoid race conditions.")]
    public float startDelay = 0f; // [NEW] Public field for staggering the start

    [Header("Video Output")]
    public RawImage remoteVideoImage;
    public Material videoMaterial;

    private RTCPeerConnection pc;
    private ClientWebSocket ws;
    private CancellationTokenSource wsCts;
    private string clientId;
    private Coroutine _signalingCoroutine;

    void Awake()
    {
        clientId = $"unity_receiver_{eyeIdentifier}_{Guid.NewGuid().ToString("N").Substring(0, 6)}";
        LogToUnityConsole("Awake() called. Instance configured.");
    }

    void Start()
    {
        if (remoteVideoImage == null)
        {
            LogToUnityConsole("ERROR: RemoteVideoImage is not assigned!", true);
            this.enabled = false;
            return;
        }

        // Start the entire process after the specified delay
        StartCoroutine(DelayedStart());
    }

    private IEnumerator DelayedStart()
    {
        if (startDelay > 0)
        {
            LogToUnityConsole($"Waiting for {startDelay} seconds before starting...");
            yield return new WaitForSeconds(startDelay);
        }
        
        LogToUnityConsole("Start() called. Beginning connection process.");
        StartSignalingProcess();
    }
    
    public void StartSignalingProcess()
    {
        LogToUnityConsole("Starting signaling process...");
        if (_signalingCoroutine != null) StopCoroutine(_signalingCoroutine);
        CleanUpPreviousConnections();
        wsCts = new CancellationTokenSource();
        _signalingCoroutine = StartCoroutine(ConnectAndProcessSignaling());
    }

    private void CleanUpPreviousConnections()
    {
        LogToUnityConsole("Cleaning up previous connections...");
        if (_signalingCoroutine != null)
        {
            StopCoroutine(_signalingCoroutine);
            _signalingCoroutine = null;
        }
        wsCts?.Cancel();
        wsCts?.Dispose();
        wsCts = null;
        ws?.Dispose();
        ws = null;
        pc?.Close();
        pc = null;
    }

    IEnumerator ConnectAndProcessSignaling()
    {
        yield return StartCoroutine(CreatePeerConnection());

        ws = new ClientWebSocket();
        Uri serverUri = new Uri(signalingServerUrl);
        LogToUnityConsole($"Attempting to connect to signaling server: {serverUri}");

        Task connectTask = ws.ConnectAsync(serverUri, wsCts.Token);
        yield return new WaitUntil(() => connectTask.IsCompleted);

        if (connectTask.IsFaulted || connectTask.IsCanceled)
        {
            LogToUnityConsole($"WebSocket connection failed. Error: {connectTask.Exception?.InnerException?.Message}", true);
            yield break;
        }

        LogToUnityConsole("Successfully connected to signaling server!");
        StartCoroutine(ReceiveSignalingMessagesLoop());
    }

    IEnumerator CreatePeerConnection()
    {
        LogToUnityConsole("Creating PeerConnection...");
        RTCConfiguration config = default;
        config.iceServers = new[] { new RTCIceServer { urls = new[] { "stun:stun.l.google.com:19302" } } };
        pc = new RTCPeerConnection(ref config);

        pc.OnIceCandidate = candidate =>
        {
            if (candidate != null && !string.IsNullOrEmpty(candidate.Candidate))
            {
                var icePayload = new CandidateData_Serializable { candidate = candidate.Candidate, sdpMLineIndex = candidate.SdpMLineIndex.GetValueOrDefault(), sdpMid = candidate.SdpMid };
                var iceMsg = new SignalingMessage { type = "ice", candidate = icePayload, from_id = clientId, eye = this.eyeIdentifier };
                StartCoroutine(SendSignalingMessageCoroutine(JsonUtility.ToJson(iceMsg)));
            }
        };

        pc.OnTrack = e =>
        {
            LogToUnityConsole($"EVENT: pc.OnTrack. Kind: {e.Track.Kind}, ID: {e.Track.Id}. Subscribing to OnVideoReceived...");
            if (e.Track.Kind == TrackKind.Video)
            {
                var videoTrack = (VideoStreamTrack)e.Track;
                RawImage targetImage = this.remoteVideoImage;
                Material targetMaterial = this.videoMaterial;
                string logPrefix = $"[WebRTCReceiver-{this.eyeIdentifier}]";

                videoTrack.OnVideoReceived += texture =>
                {
                    // [CRUCIAL DEBUG LOG] This log will tell us if the event fired.
                    Debug.LogWarning($"{logPrefix} <<<<< EVENT: videoTrack.OnVideoReceived FIRED! Texture received. >>>>>");
                    
                    Action updateUiAction = () =>
                    {
                        if (targetImage != null)
                        {
                            Debug.Log($"{logPrefix} Assigning texture to RawImage '{targetImage.name}' on main thread.");
                            targetImage.texture = texture;
                            targetImage.enabled = true;
                            if (targetMaterial != null)
                            {
                                targetImage.material = targetMaterial;
                                targetImage.material.mainTexture = texture;
                            }
                        }
                    };
                    UnityMainThreadDispatcher.Instance().Enqueue(updateUiAction);
                };
            }
        };

        pc.OnConnectionStateChange += state => LogToUnityConsole($"PeerConnection State Changed: {state}");
        
        var transceiver = pc.AddTransceiver(TrackKind.Video);
        transceiver.Direction = RTCRtpTransceiverDirection.RecvOnly;
        
        LogToUnityConsole("PeerConnection created and video transceiver (RecvOnly) added.");
        yield break;
    }

    IEnumerator ReceiveSignalingMessagesLoop()
    {
        var buffer = new ArraySegment<byte>(new byte[8192]);
        while (ws != null && ws.State == WebSocketState.Open)
        {
            Task<WebSocketReceiveResult> receiveTask;
            try { receiveTask = ws.ReceiveAsync(buffer, wsCts.Token); }
            catch (Exception e) { LogToUnityConsole($"Exception when starting ReceiveAsync: {e.Message}", true); break; }
            yield return new WaitUntil(() => receiveTask.IsCompleted);
            if (receiveTask.IsFaulted || receiveTask.IsCanceled) { LogToUnityConsole($"WebSocket receive task failed/canceled. Error: {receiveTask.Exception?.InnerException?.Message}", true); break; }
            var result = receiveTask.Result;
            if (result.MessageType == WebSocketMessageType.Close) { LogToUnityConsole($"WebSocket closed by server: {result.CloseStatusDescription}"); break; }
            string messageStr = Encoding.UTF8.GetString(buffer.Array, 0, result.Count);
            StartCoroutine(HandleSignalingMessageCoroutine(messageStr));
        }
    }
    
    IEnumerator HandleSignalingMessageCoroutine(string messageStr)
    {
        SignalingMessage msg;
        try { msg = JsonUtility.FromJson<SignalingMessage>(messageStr); }
        catch (Exception e) { LogToUnityConsole($"JSON Parse Error: {e.Message}", true); yield break; }
        if (pc == null) { yield break; }
        switch (msg.type)
        {
            case "offer":
                var offerDesc = new RTCSessionDescription { type = RTCSdpType.Offer, sdp = msg.sdp };
                var setRemoteOp = pc.SetRemoteDescription(ref offerDesc);
                yield return setRemoteOp;
                if (setRemoteOp.IsError) { LogToUnityConsole($"SetRemoteDesc Error: {setRemoteOp.Error.message}", true); yield break; }
                var createAnswerOp = pc.CreateAnswer();
                yield return createAnswerOp;
                if (createAnswerOp.IsError) { LogToUnityConsole($"CreateAnswer Error: {createAnswerOp.Error.message}", true); yield break; }
                var answerDesc = createAnswerOp.Desc;
                var setLocalOp = pc.SetLocalDescription(ref answerDesc);
                yield return setLocalOp;
                if (setLocalOp.IsError) { LogToUnityConsole($"SetLocalDesc Error: {setLocalOp.Error.message}", true); yield break; }
                var answerToSend = new SignalingMessage { type = "answer", sdp = answerDesc.sdp, from_id = clientId, eye = this.eyeIdentifier };
                yield return StartCoroutine(SendSignalingMessageCoroutine(JsonUtility.ToJson(answerToSend)));
                break;
            case "ice":
                if (msg.candidate != null && !string.IsNullOrEmpty(msg.candidate.candidate))
                {
                    var iceCandidateInit = new RTCIceCandidateInit { candidate = msg.candidate.candidate, sdpMLineIndex = msg.candidate.sdpMLineIndex, sdpMid = "video0" };
                    pc.AddIceCandidate(new RTCIceCandidate(iceCandidateInit));
                }
                break;
        }
    }

    IEnumerator SendSignalingMessageCoroutine(string message)
    {
        if (ws != null && ws.State == WebSocketState.Open)
        {
            var buffer = new ArraySegment<byte>(Encoding.UTF8.GetBytes(message));
            var sendTask = ws.SendAsync(buffer, WebSocketMessageType.Text, true, wsCts.Token);
            yield return new WaitUntil(() => sendTask.IsCompleted);
            if (sendTask.IsFaulted) { LogToUnityConsole($"Error sending message: {sendTask.Exception?.InnerException?.Message}", true); }
        }
    }

    private void OnDestroy() { CleanUpPreviousConnections(); }
    private void OnApplicationQuit() { CleanUpPreviousConnections(); }
    private void LogToUnityConsole(string message, bool isError = false)
    {
        string logMessage = $"[WebRTCReceiver-{eyeIdentifier}] {message}";
        if (isError) { Debug.LogError(logMessage, this.gameObject); }
        else { Debug.Log(logMessage, this.gameObject); }
    }
}