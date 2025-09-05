import argparse
import asyncio
import json
import logging
import os
import ssl
import threading
import weakref
import uuid

from aiohttp import web, WSMsgType

try:
    import gi
    gi.require_version('Gst', '1.0')
    gi.require_version('GstWebRTC', '1.0')
    gi.require_version('GstSdp', '1.0')
    from gi.repository import Gst, GstWebRTC, GstSdp, GLib
    Gst.init(None)
    gst_init_logger = logging.getLogger("GstInit")
    gst_init_logger.info(f"GStreamer {Gst.version_string()} and PyGObject {gi.__version__} initialized.")
except Exception as e:
    logging.critical(f"CRITICAL_ERROR: PyGObject/GStreamer init failed: {e}", exc_info=True)
    raise

ROOT = os.path.dirname(__file__)
logger = logging.getLogger("gstreamer_webrtc_sender")

CAM_DEVICE_CFG = "/dev/video0"
VIDEO_WIDTH_CFG = 3840
VIDEO_HEIGHT_CFG = 2160
VIDEO_FPS_CFG = 30
VIDEO_CAPS_CFG = f"video/x-h264,width={VIDEO_WIDTH_CFG},height={VIDEO_HEIGHT_CFG},framerate={VIDEO_FPS_CFG}/1,stream-format=byte-stream,alignment=au"
STUN_SERVER_CFG = "stun://stun.l.google.com:19302"

WEBSOCKETS = weakref.WeakSet()
PEER_CONTEXTS = {}

glib_main_loop = None
gstreamer_thread = None
main_asyncio_loop_ref = None

def get_unique_pc_id():
    return f"gst-peer-{uuid.uuid4().hex[:8]}"

def safe_get_ws_remote_address(ws_client):
    try:
        if hasattr(ws_client, 'request') and ws_client.request and hasattr(ws_client.request, 'remote'):
            return ws_client.request.remote
    except Exception:
        pass
    return "UnknownClient"

def on_gst_negotiation_needed(element, ws_client):
    context = PEER_CONTEXTS.get(ws_client)
    if not context: return
    pc_id = context["pc_id"]
    logger.info(f"GstThread [{pc_id}]: 'on-negotiation-needed'. Creating offer...")
    promise = Gst.Promise.new_with_change_func(on_gst_offer_created, element, ws_client)
    element.emit("create-offer", None, promise)

def on_gst_offer_created(promise, rtcbin_element, ws_client):
    context = PEER_CONTEXTS.get(ws_client)
    if not context: return
    pc_id = context["pc_id"]
    logger.info(f"GstThread [{pc_id}]: Offer creation promise changed.")
    offer_sdp_text = None
    try:
        reply_result = promise.wait()
        if reply_result != Gst.PromiseResult.REPLIED:
            logger.error(f"GstThread [{pc_id}]: SDP Offer creation failed. Result: {reply_result.value_nick if reply_result else 'None'}")
            return

        reply_struct = promise.get_reply()
        if not reply_struct or not reply_struct.has_field("offer"):
            logger.error(f"GstThread [{pc_id}]: Invalid reply struct or no 'offer' field. Struct: {reply_struct.to_string() if reply_struct else 'None'}")
            return

        offer_description = reply_struct.get_value("offer")
        if not offer_description or not hasattr(offer_description, 'sdp') or not hasattr(offer_description.sdp, 'as_text'):
            logger.error(f"GstThread [{pc_id}]: Invalid offer description or sdp attribute. Offer: {offer_description}")
            return

        offer_sdp_text = offer_description.sdp.as_text()
        logger.info(f"GstThread [{pc_id}]: SDP Offer created (len: {len(offer_sdp_text)}). Setting local description...")

        promise_set_local = Gst.Promise.new()
        rtcbin_element.emit("set-local-description", offer_description, promise_set_local)
        promise_set_local.interrupt()
        logger.info(f"GstThread [{pc_id}]: 'set-local-description' emitted with the offer.")

    except Exception as e:
        logger.error(f"GstThread [{pc_id}]: Exception during offer creation/setting local desc: {e}", exc_info=True)
        return

    if offer_sdp_text: # Check if SDP text was successfully obtained
        if not ws_client.closed and main_asyncio_loop_ref and main_asyncio_loop_ref.is_running():
            offer_message = {"type": "offer", "sdp": offer_sdp_text, "sender_id": pc_id}
            remote_addr_for_log = safe_get_ws_remote_address(ws_client)
            logger.info(f"GstThread [{pc_id}]: Sending Offer to WebSocket client {remote_addr_for_log}")
            asyncio.run_coroutine_threadsafe(ws_client.send_json(offer_message), main_asyncio_loop_ref)
        else:
            logger.warning(f"GstThread [{pc_id}]: WebSocket not available/open or asyncio loop not running. Cannot send offer.")
    else:
        logger.error(f"GstThread [{pc_id}]: offer_sdp_text was None after GObject calls, cannot send offer.")

def on_gst_ice_candidate(element, sdp_m_line_index, candidate_str, ws_client):
    context = PEER_CONTEXTS.get(ws_client)
    if not context: return
    pc_id = context["pc_id"]
    logger.info(f"GstThread [{pc_id}]: ICE candidate: mline={sdp_m_line_index}, cand='{candidate_str[:50]}...'")
    if not ws_client.closed and main_asyncio_loop_ref and main_asyncio_loop_ref.is_running():
        ice_message = {"type": "ice", "candidate": {"candidate": candidate_str, "sdpMLineIndex": sdp_m_line_index}, "sender_id": pc_id}
        asyncio.run_coroutine_threadsafe(ws_client.send_json(ice_message), main_asyncio_loop_ref)
    else:
        logger.warning(f"GstThread [{pc_id}]: WebSocket not available or asyncio loop not running. Cannot send ICE candidate.")

def gst_thread_manage_pipeline(ws_client, pc_id_param, action="create"):
    # ... (This function can remain mostly the same as in your last complete code)
    global PEER_CONTEXTS
    logger.info(f"GstThread [{pc_id_param}]: Attempting to {action} GStreamer pipeline.")

    context = PEER_CONTEXTS.get(ws_client) # Context should exist if action is "create" and called from websocket_handler
    pipeline_from_context = context.get("pipeline") if context else None

    if action == "create":
        if pipeline_from_context is not None:
            logger.warning(f"GstThread [{pc_id_param}]: Pipeline already exists for this client.")
            return False

        # Use global config variables that are set from command-line args
        pipeline_str = (
            f"webrtcbin name=webrtc_{pc_id_param} bundle-policy=max-bundle stun-server='{STUN_SERVER_CFG}' "
            f"v4l2src device={CAM_DEVICE_CFG} ! {VIDEO_CAPS_CFG} ! "
            f"h264parse ! rtph264pay config-interval=-1 aggregate-mode=zero-latency ! "
            f"application/x-rtp,media=video,encoding-name=H264,payload=96 ! webrtc_{pc_id_param}. "
        )
        logger.info(f"GstThread [{pc_id_param}]: Pipeline string: {pipeline_str}")

        pipeline = None # Define pipeline here to ensure it's in scope for finally
        try:
            pipeline = Gst.parse_launch(pipeline_str)
            webrtc_element = pipeline.get_by_name(f"webrtc_{pc_id_param}")

            if not pipeline or not webrtc_element:
                raise RuntimeError(f"Failed to parse pipeline or find webrtcbin element 'webrtc_{pc_id_param}'.")

            webrtc_element.connect("on-negotiation-needed", on_gst_negotiation_needed, ws_client)
            webrtc_element.connect("on-ice-candidate", on_gst_ice_candidate, ws_client)

            if context: # Update the context which was created in websocket_handler
                context["pipeline"] = pipeline
                context["webrtcbin"] = webrtc_element
            else: # Should not happen if called correctly
                logger.error(f"GstThread [{pc_id_param}]: CRITICAL - PEER_CONTEXTS[ws_client] was None during pipeline creation!")
                raise RuntimeError(f"Context for {pc_id_param} disappeared.")

            ret = pipeline.set_state(Gst.State.PLAYING)
            if ret == Gst.StateChangeReturn.FAILURE:
                raise RuntimeError(f"Failed to set pipeline to PLAYING (ret: {ret.value_nick}).")
            logger.info(f"GstThread [{pc_id_param}]: Pipeline for {pc_id_param} set to PLAYING (or ASYNC).")
        except Exception as e:
            logger.error(f"GstThread [{pc_id_param}]: Error creating GStreamer pipeline: {e}", exc_info=True)
            if pipeline:
                try: pipeline.set_state(Gst.State.NULL)
                except: pass # Best effort
            if context: # context should still exist
                context["pipeline"] = None
                context["webrtcbin"] = None
            if main_asyncio_loop_ref and not ws_client.closed:
                asyncio.run_coroutine_threadsafe(ws_client.close(code=1011, message="GStreamer pipeline creation error"), main_asyncio_loop_ref)
        return False

    elif action == "destroy":
        if pipeline_from_context:
            logger.info(f"GstThread [{pc_id_param}]: Setting pipeline for {pc_id_param} to NULL.")
            pipeline_from_context.set_state(Gst.State.NULL)
            if context: # Context should exist
                context["pipeline"] = None
                context["webrtcbin"] = None
        else:
            logger.warning(f"GstThread [{pc_id_param}]: No pipeline found to destroy for {pc_id_param}.")

        # Remove the entire context for this ws_client after handling its pipeline
        if ws_client in PEER_CONTEXTS:
             del PEER_CONTEXTS[ws_client]
             logger.info(f"GstThread [{pc_id_param}]: Removed context for disconnected client.")
        return False
    return False

def gstreamer_main_loop_thread_runner():
    # ... (same as your last version) ...
    global glib_main_loop
    logger.info("GStreamerThread: Starting GLib.MainLoop...")
    glib_main_loop = GLib.MainLoop()
    try:
        glib_main_loop.run()
    except Exception as e:
        logger.error(f"GStreamerThread: GLib.MainLoop exited with error: {e}", exc_info=True)
    finally:
        logger.info("GStreamerThread: GLib.MainLoop finished.")


async def websocket_handler(request):
    # ... (same as your last version, but ensure pc_id is from PEER_CONTEXTS for logging if ws is key) ...
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    WEBSOCKETS.add(ws)

    pc_id = get_unique_pc_id()
    PEER_CONTEXTS[ws] = {"pc_id": pc_id, "pipeline": None, "webrtcbin": None}
    remote_addr_str = safe_get_ws_remote_address(ws)
    logger.info(f"WebSocket client {remote_addr_str} connected. Assigned pc_id: {pc_id}. Total clients: {len(WEBSOCKETS)}")

    if glib_main_loop and glib_main_loop.is_running():
        GLib.idle_add(gst_thread_manage_pipeline, ws, pc_id, "create")
    else:
        logger.error(f"[{pc_id}] GLib main loop not running! Cannot start GStreamer pipeline for new client.")
        await ws.close(code=1011, message="Server GStreamer thread not ready")
        WEBSOCKETS.discard(ws)
        if ws in PEER_CONTEXTS: del PEER_CONTEXTS[ws]
        return ws

    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                context = PEER_CONTEXTS.get(ws)
                if not context:
                    logger.warning(f"Received message for unknown/cleaned-up WebSocket from {remote_addr_str}")
                    continue

                current_pc_id = context["pc_id"]
                try:
                    data = json.loads(msg.data)
                    logger.info(f"WebSocket [{current_pc_id}] received: {data.get('type', 'UnknownType')}")
                except json.JSONDecodeError:
                    logger.warning(f"WebSocket [{current_pc_id}] received non-JSON message: {msg.data[:100]}")
                    continue

                webrtc_el = context.get("webrtcbin")
                if not webrtc_el:
                    logger.warning(f"[{current_pc_id}] No webrtcbin element for this WebSocket. Ignoring '{data.get('type')}' message.")
                    continue

                if data["type"] == "answer": # Answer from web client
                    sdp_text = data["sdp"]
                    logger.info(f"[{current_pc_id}] Received Answer SDP. Setting remote description...")
                    def _task_set_remote_answer():
                        try:
                            logger.debug(f"GstThread [{current_pc_id}]: Preparing to set remote description (Answer)...")
                            result, sdp_msg = GstSdp.SDPMessage.new_from_text(sdp_text)
                            if result != GstSdp.SDPResult.OK:
                                logger.error(f"GstThread [{current_pc_id}]: Failed to parse Answer SDP text. Result: {result}")
                                return False

                            answer = GstWebRTC.WebRTCSessionDescription.new(GstWebRTC.WebRTCSDPType.ANSWER, sdp_msg)
                            promise = Gst.Promise.new()
                            webrtc_el.emit("set-remote-description", answer, promise)
                            promise.interrupt() # Don't block, just fire and forget for now
                            logger.info(f"GstThread [{current_pc_id}]: 'set-remote-description' (Answer) emitted.")
                        except Exception as e_task: logger.error(f"GstThread [{current_pc_id}] Error in _task_set_remote_answer: {e_task}", exc_info=True)
                        return False # Important for GLib.idle_add
                    GLib.idle_add(_task_set_remote_answer)

                elif data["type"] == "ice": # ICE from web client
                    candidate_info = data.get("candidate", {})
                    candidate = candidate_info.get("candidate")
                    sdp_m_line_index = candidate_info.get("sdpMLineIndex")
                    if candidate and sdp_m_line_index is not None:
                        logger.info(f"[{current_pc_id}] Received ICE candidate from {data.get('from_id', 'client')}. Adding...")
                        GLib.idle_add(lambda: webrtc_el.emit("add-ice-candidate", sdp_m_line_index, candidate) or False)
                    else:
                        logger.warning(f"[{current_pc_id}] Received incomplete ICE candidate: {data}")
            elif msg.type == WSMsgType.ERROR:
                logger.error(f"WebSocket for {PEER_CONTEXTS.get(ws, {}).get('pc_id', request.remote)} closed with exception {ws.exception()}")
    except Exception as e:
        logger.error(f"WebSocket handler error for {PEER_CONTEXTS.get(ws, {}).get('pc_id', request.remote)}: {e}", exc_info=True)
    finally:
        pc_id_on_close = PEER_CONTEXTS.get(ws, {}).get("pc_id", remote_addr_str + "_on_close")
        logger.info(f"WebSocket client {pc_id_on_close} disconnected.")
        WEBSOCKETS.discard(ws)
        if glib_main_loop and glib_main_loop.is_running():
            GLib.idle_add(gst_thread_manage_pipeline, ws, pc_id_on_close, "destroy")
        else:
            context_to_remove = PEER_CONTEXTS.pop(ws, None)
            if context_to_remove and context_to_remove.get("pipeline"):
                 context_to_remove["pipeline"].set_state(Gst.State.NULL)

    return ws

def on_answer_created_for_remote_offer_aiohttp(promise, rtcbin_element, ws_client):
    # This function is kept for completeness if a client sends an offer,
    # but in our current flow GStreamer sends the offer.
    context = PEER_CONTEXTS.get(ws_client)
    if not context: return
    pc_id = context["pc_id"]
    logger.info(f"GstThread [{pc_id}]: Answer (for remote offer from client) creation promise changed.")
    # ... (rest of the logic is similar to on_gst_offer_created but sends "answer") ...
    # This part needs to be fully fleshed out if client-sends-offer is a primary path.
    # For now, GStreamer sends offer, so this callback might not be hit often.
    # Just log for now if it is hit.
    try:
        reply_result = promise.wait()
        if reply_result != Gst.PromiseResult.REPLIED:
            logger.error(f"GstThread [{pc_id}]: SDP Answer (for remote offer) creation failed. Result: {reply_result.value_nick if reply_result else 'None'}")
            return
        logger.info(f"GstThread [{pc_id}]: Successfully created an answer for a remote offer (if this path was taken).")
    except Exception as e:
        logger.error(f"GstThread [{pc_id}]: Exception in on_answer_created_for_remote_offer_aiohttp: {e}", exc_info=True)


async def on_aiohttp_startup(app_instance):
    global gstreamer_thread, main_asyncio_loop_ref
    main_asyncio_loop_ref = asyncio.get_running_loop()
    logger.info("MainThread: Starting GStreamer main loop thread on app startup...")
    gstreamer_thread = threading.Thread(target=gstreamer_main_loop_thread_runner, daemon=True, name="GStreamerMainLoopThread")
    gstreamer_thread.start()

async def on_aiohttp_cleanup(app_instance):
    logger.info("MainThread: Application cleanup initiated. Stopping GStreamer pipelines and thread...")

    active_ws_clients_copy = list(PEER_CONTEXTS.keys())
    for ws_client in active_ws_clients_copy:
        pc_id_to_stop = PEER_CONTEXTS.get(ws_client, {}).get("pc_id", "UnknownPC_cleanup")
        if glib_main_loop and glib_main_loop.is_running():
            GLib.idle_add(gst_thread_manage_pipeline, ws_client, pc_id_to_stop, "destroy")
        else:
            context = PEER_CONTEXTS.pop(ws_client, None) # Ensure removal
            if context and context.get("pipeline"):
                logger.warning(f"MainThread: GLib loop not running, directly setting pipeline for {pc_id_to_stop} to NULL.")
                context["pipeline"].set_state(Gst.State.NULL)

    if glib_main_loop and glib_main_loop.is_running():
        logger.info("MainThread: Requesting GLib main loop to quit.")
        glib_main_loop.quit()

    if gstreamer_thread and gstreamer_thread.is_alive():
        logger.info("MainThread: Joining GStreamer thread...")
        gstreamer_thread.join(timeout=10.0)
        if gstreamer_thread.is_alive(): logger.warning("GStreamer thread did not exit cleanly on app cleanup.")

    logger.info(f"Closing {len(WEBSOCKETS)} remaining WebSocket connections directly.")
    await asyncio.gather(*(ws.close(code=1000, message="Server shutdown") for ws in list(WEBSOCKETS) if not ws.closed), return_exceptions=True)
    WEBSOCKETS.clear()
    PEER_CONTEXTS.clear()
    logger.info("Application cleanup finished.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GStreamer WebRTC Sender with aiohttp Signaling")
    parser.add_argument("--cam-device", default="/dev/video0", help="Camera device for GStreamer v4l2src")
    parser.add_argument("--width", type=int, default=3840)
    parser.add_argument("--height", type=int, default=2160)
    parser.add_argument("--fps", type=int, default=30) # Defaulting to 30fps as 60fps 4K can be very demanding
    parser.add_argument("--host", default="0.0.0.0", help="Host for HTTP/WebSocket server")
    parser.add_argument("--port", type=int, default=8080, help="Port for HTTP/WebSocket server")
    parser.add_argument("--verbose", "-v", action="store_true", help="Enable DEBUG logging")

    args = parser.parse_args()

    CAM_DEVICE_CFG = args.cam_device
    VIDEO_WIDTH_CFG = args.width
    VIDEO_HEIGHT_CFG = args.height
    VIDEO_FPS_CFG = args.fps
    VIDEO_CAPS_CFG = f"video/x-h264,width={VIDEO_WIDTH_CFG},height={VIDEO_HEIGHT_CFG},framerate={VIDEO_FPS_CFG}/1,stream-format=byte-stream,alignment=au"

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(level=log_level, format='%(asctime)s %(levelname)-8s %(name)-28s Thread:%(threadName)-18s Func:%(funcName)-30s Line:%(lineno)-4d MSG: %(message)s')
    logger.info(f"Logger level set to: {logging.getLevelName(log_level)}")

    logging.getLogger("aiohttp.web").setLevel(logging.INFO if not args.verbose else logging.DEBUG)

    if "GST_DEBUG" not in os.environ:
         os.environ["GST_DEBUG"] = "webrtcbin:2,rtp:1,ice:1,dtls:1,v4l2src:2,h264parse:2,*:1"
    logger.info(f"Using GStreamer debug level: {os.environ['GST_DEBUG']}")

    app = web.Application()
    app.on_startup.append(on_aiohttp_startup)
    app.on_cleanup.append(on_aiohttp_cleanup)

    app.router.add_get("/", lambda r: web.FileResponse(os.path.join(ROOT, 'webrtc_receiver_test.html')))
    app.router.add_get("/ws", websocket_handler)

    logger.info(f"Starting server on http://{args.host}:{args.port} (WebSocket at /ws)")
    logger.info(f"Using camera {CAM_DEVICE_CFG} at {VIDEO_WIDTH_CFG}x{VIDEO_HEIGHT_CFG}@{VIDEO_FPS_CFG}fps, H.264 output expected.")

    try:
        web.run_app(app, host=args.host, port=args.port, access_log=None)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Server shutting down...")
    except OSError as e:
        if e.errno == 98:
            logger.critical(f"CRITICAL: Port {args.port} on host {args.host} is already in use. {e}")
        elif e.errno == 99:
            logger.critical(f"CRITICAL: Cannot assign requested address {args.host}. Is this IP correct and active on this machine? {e}")
        else:
            logger.critical(f"CRITICAL: Unhandled OSError in main server run: {e}", exc_info=True)
    except Exception as e_main:
        logger.critical(f"CRITICAL: Unhandled exception in main server run: {e_main}", exc_info=True)
    finally:
        if glib_main_loop and glib_main_loop.is_running():
            logger.info("MainThread: Final attempt to quit GLib main loop from __main__ finally.")
            glib_main_loop.quit()
        if gstreamer_thread and gstreamer_thread.is_alive():
            logger.warning("MainThread: GStreamer thread still alive at very end of __main__. Forcing join.")
            gstreamer_thread.join(timeout=2)
        logger.info("Application main has fully exited.")