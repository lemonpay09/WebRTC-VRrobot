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

# GStreamer and PyGObject Initialization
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

# --- Configuration Defaults ---
DEFAULT_LEFT_CAM_DEVICE = "/dev/video0"
DEFAULT_RIGHT_CAM_DEVICE = "/dev/video2"
DEFAULT_VIDEO_WIDTH = 3840
DEFAULT_VIDEO_HEIGHT = 2160
DEFAULT_VIDEO_FPS = 30
DEFAULT_STUN_SERVER_URL = "stun://stun.l.google.com:19302"
DEFAULT_HTTP_HOST = "0.0.0.0"
DEFAULT_HTTP_PORT = 8080
DEFAULT_GST_DEBUG_LEVEL = "webrtcbin:2,rtp:1,ice:1,dtls:1,v4l2src:3,h264parse:3,*:1"

# --- Module-level Global Variables ---
CAM_DEVICES = {}
VIDEO_WIDTH_ACTUAL = 0
VIDEO_HEIGHT_ACTUAL = 0
VIDEO_FPS_CURRENT = 0
STUN_SERVER_URL_GLOBAL = ""
VIDEO_CAPS_FROM_CAMERA_TEMPLATE = "video/x-h264,width={width},height={height},framerate={fps}/1,stream-format=byte-stream,alignment=au"
VIDEO_CAPS_FROM_CAMERA = ""

PEER_CONTEXTS = weakref.WeakKeyDictionary()
WS_CLIENT_TO_PCID_MAP = weakref.WeakKeyDictionary()

glib_main_loop = None
gstreamer_thread = None
main_asyncio_loop_ref = None

def get_unique_id_for_eye(eye_type):
    return f"gst-peer-{eye_type}-{uuid.uuid4().hex[:6]}"

def safe_get_ws_remote_address(ws_client):
    try:
        if hasattr(ws_client, 'request') and ws_client.request and hasattr(ws_client.request, 'remote'):
            return ws_client.request.remote
    except: pass
    return "UnknownClient"

def on_gst_negotiation_needed(element, user_data_tuple):
    ws_client, eye_type, pc_id = user_data_tuple
    context = PEER_CONTEXTS.get(ws_client)
    if not context or context.get("pc_id") != pc_id or context.get("webrtcbin") != element:
        logger.warning(f"GstThread [{pc_id} ({eye_type})]: on_negotiation_needed for stale context. Element: {element.get_name() if element else 'None'}")
        return
    logger.info(f"GstThread [{pc_id} ({eye_type})]: 'on-negotiation-needed'. Creating offer...")
    promise = Gst.Promise.new_with_change_func(on_gst_offer_created, element, user_data_tuple)
    element.emit("create-offer", None, promise)

def on_gst_offer_created(promise, rtcbin_element, user_data_tuple):
    ws_client, eye_type, pc_id = user_data_tuple
    context = PEER_CONTEXTS.get(ws_client)
    if not context or context.get("pc_id") != pc_id or context.get("webrtcbin") != rtcbin_element:
        logger.warning(f"GstThread [{pc_id} ({eye_type})]: on_offer_created for stale context. Element: {rtcbin_element.get_name()}")
        return

    logger.info(f"GstThread [{pc_id} ({eye_type})]: Offer creation promise changed.")
    offer_sdp_text = None
    try:
        if ws_client.closed:
            logger.warning(f"GstThread [{pc_id} ({eye_type})]: Original WebSocket client closed. Aborting offer send."); return

        reply_result = promise.wait()
        if reply_result != Gst.PromiseResult.REPLIED:
            logger.error(f"GstThread [{pc_id} ({eye_type})]: SDP Offer creation failed: {reply_result.value_nick if reply_result else 'None'}"); return
        reply_struct = promise.get_reply()
        if not reply_struct or not reply_struct.has_field("offer"):
            logger.error(f"GstThread [{pc_id} ({eye_type})]: Invalid reply struct or no 'offer'."); return
        offer_description = reply_struct.get_value("offer")
        if not offer_description or not hasattr(offer_description, 'sdp') or not hasattr(offer_description.sdp, 'as_text'):
            logger.error(f"GstThread [{pc_id} ({eye_type})]: Invalid offer_description or sdp."); return

        offer_sdp_text = offer_description.sdp.as_text()
        logger.info(f"GstThread [{pc_id} ({eye_type})]: SDP Offer created. Setting local description...")
        promise_set_local = Gst.Promise.new(); rtcbin_element.emit("set-local-description", offer_description, promise_set_local); promise_set_local.interrupt()
        logger.info(f"GstThread [{pc_id} ({eye_type})]: 'set-local-description' emitted.")
    except Exception as e:
        logger.error(f"GstThread [{pc_id} ({eye_type})]: Exception in on_gst_offer_created: {e}", exc_info=True); return

    if offer_sdp_text:
        if not ws_client.closed and main_asyncio_loop_ref and main_asyncio_loop_ref.is_running():
            offer_message = {"type": "offer", "sdp": offer_sdp_text, "sender_id": pc_id, "eye": eye_type}
            asyncio.run_coroutine_threadsafe(ws_client.send_json(offer_message), main_asyncio_loop_ref)
            logger.info(f"GstThread [{pc_id} ({eye_type})]: Offer sent successfully to {safe_get_ws_remote_address(ws_client)}.")
        else:
            logger.warning(f"GstThread [{pc_id} ({eye_type})]: WS (state: {'open' if not ws_client.closed else 'closed'}) not available for offer.")
    else:
        logger.error(f"GstThread [{pc_id} ({eye_type})]: offer_sdp_text was None. Cannot send.")

def on_gst_ice_candidate(element, sdp_m_line_index, candidate_str, user_data_tuple):
    ws_client, eye_type, pc_id = user_data_tuple
    context = PEER_CONTEXTS.get(ws_client)
    if not context or context.get("pc_id") != pc_id or context.get("webrtcbin") != element: return

    logger.info(f"GstThread [{pc_id} ({eye_type})]: ICE candidate: mline={sdp_m_line_index}, cand='{candidate_str[:50]}...'")
    if not ws_client.closed and main_asyncio_loop_ref and main_asyncio_loop_ref.is_running():
        ice_message = {"type": "ice", "candidate": {"candidate": candidate_str, "sdpMLineIndex": sdp_m_line_index}, "sender_id": pc_id, "eye": eye_type}
        asyncio.run_coroutine_threadsafe(ws_client.send_json(ice_message), main_asyncio_loop_ref)
    else:
        logger.warning(f"GstThread [{pc_id} ({eye_type})]: WS (state: {'open' if not ws_client.closed else 'closed'}) not available for ICE.")

def build_gstreamer_pipeline_direct_h264(eye_type, pc_id_param):
    cam_device_path = CAM_DEVICES.get(eye_type)
    if not cam_device_path:
        logger.error(f"GstThread [{pc_id_param}]: No camera for eye '{eye_type}'. Devices: {CAM_DEVICES}")
        return None

    current_caps = VIDEO_CAPS_FROM_CAMERA_TEMPLATE.format(
        width=VIDEO_WIDTH_ACTUAL, height=VIDEO_HEIGHT_ACTUAL, fps=VIDEO_FPS_CURRENT
    )
    pipeline_str = (
        f"webrtcbin name=webrtc_{pc_id_param} bundle-policy=max-bundle stun-server='{STUN_SERVER_URL_GLOBAL}' "
        f"v4l2src device={cam_device_path} ! {current_caps} "
        f"! h264parse config-interval=-1 ! rtph264pay config-interval=-1 aggregate-mode=zero-latency ! "
        f"application/x-rtp,media=video,encoding-name=H264,payload=96 ! webrtc_{pc_id_param}. "
    )
    return pipeline_str

def gst_thread_manage_pipeline(ws_client_param, pc_id_param, eye_type_param, action="create"):
    global PEER_CONTEXTS
    logger.info(f"GstThread [{pc_id_param} ({eye_type_param})]: Attempting to {action} GStreamer pipeline.")

    if action == "create":
        context = PEER_CONTEXTS.get(ws_client_param) # Context is keyed by ws_client
        if not context:
             logger.error(f"GstThread [{pc_id_param} ({eye_type_param})]: Context missing for ws_client {ws_client_param} during create."); return False
        if context.get("pc_id") != pc_id_param or context.get("eye") != eye_type_param:
             logger.error(f"GstThread [{pc_id_param} ({eye_type_param})]: Context mismatch for ws_client. Expected {pc_id_param}/{eye_type_param}, got {context.get('pc_id')}/{context.get('eye')}"); return False
        if context.get("pipeline") is not None:
            logger.warning(f"GstThread [{pc_id_param} ({eye_type_param})]: Pipeline already exists."); return False

        pipeline_str = build_gstreamer_pipeline_direct_h264(eye_type_param, pc_id_param)
        if not pipeline_str:
            logger.error(f"GstThread [{pc_id_param} ({eye_type_param})]: Failed to build pipeline string.");
            PEER_CONTEXTS.pop(ws_client_param, None); return False

        logger.info(f"GstThread [{pc_id_param} ({eye_type_param})]: Final pipeline: {pipeline_str}")
        pipeline = None
        webrtc_element = None
        try:
            pipeline = Gst.parse_launch(pipeline_str)
            webrtc_element = pipeline.get_by_name(f"webrtc_{pc_id_param}")
            if not pipeline or not webrtc_element: raise RuntimeError("Parse/Get webrtcbin failed.")

            webrtc_element.connect("on-negotiation-needed", on_gst_negotiation_needed, (ws_client_param, eye_type_param, pc_id_param))
            webrtc_element.connect("on-ice-candidate", on_gst_ice_candidate, (ws_client_param, eye_type_param, pc_id_param))

            context["pipeline"] = pipeline
            context["webrtcbin"] = webrtc_element

            ret = pipeline.set_state(Gst.State.PLAYING)
            if ret == Gst.StateChangeReturn.FAILURE:
                bus = pipeline.get_bus(); gst_err_msg = "Gst PLAYING error"
                if bus: err_poll=bus.poll(Gst.MessageType.ERROR,Gst.SECOND/10); err_p,_ = err_poll.parse_error() if err_poll else (None,None); gst_err_msg=err_p.message if err_p else gst_err_msg
                raise RuntimeError(f"Set PLAYING failed (ret: {ret.value_nick}). Detail: {gst_err_msg}")
            logger.info(f"GstThread [{pc_id_param} ({eye_type_param})]: Pipeline set to PLAYING.")
        except Exception as e:
            logger.error(f"GstThread [{pc_id_param} ({eye_type_param})]: Error creating pipeline: {e}", exc_info=True)
            if pipeline: pipeline.set_state(Gst.State.NULL)
            ctx_on_fail = PEER_CONTEXTS.pop(ws_client_param, None)
            if main_asyncio_loop_ref and ws_client_param and not ws_client_param.closed:
                asyncio.run_coroutine_threadsafe(ws_client_param.close(code=1011, message=f"Gst error {eye_type_param}"), main_asyncio_loop_ref)
        return False

    elif action == "destroy":
        context_to_destroy = PEER_CONTEXTS.pop(ws_client_param, None)
        if context_to_destroy:
            pipeline_to_destroy = context_to_destroy.get("pipeline")
            # pc_id_param and eye_type_param are passed for logging consistency
            if pipeline_to_destroy:
                logger.info(f"GstThread [{pc_id_param} ({eye_type_param})]: Setting pipeline to NULL.")
                pipeline_to_destroy.set_state(Gst.State.NULL)
            logger.info(f"GstThread [{pc_id_param} ({eye_type_param})]: Context removed for WS {ws_client_param}.")
        else:
            logger.warning(f"GstThread [{pc_id_param} ({eye_type_param})]: No context to destroy for ws_client {ws_client_param}.")
        return False
    return False

def gstreamer_main_loop_thread_runner(): # Identical
    global glib_main_loop; logger.info("GStreamerThread: Starting GLib.MainLoop...");
    glib_main_loop = GLib.MainLoop();
    try: glib_main_loop.run()
    finally: logger.info("GStreamerThread: GLib.MainLoop finished.")

# === MODIFIED websocket_handler ===
async def websocket_handler(request):
    ws_path = request.path
    eye_type = None
    if ws_path == "/ws_left": eye_type = "left"
    elif ws_path == "/ws_right": eye_type = "right"
    else: return web.WebSocketResponse(status=404)

    ws = web.WebSocketResponse(); await ws.prepare(request)
    # WEBSOCKETS.add(ws) # Not strictly needed as PEER_CONTEXTS uses ws as key

    pc_id = get_unique_id_for_eye(eye_type)
    PEER_CONTEXTS[ws] = {"pc_id": pc_id, "eye": eye_type, "pipeline": None, "webrtcbin": None}
    remote_addr_str = safe_get_ws_remote_address(ws) # For logging disconnected client
    logger.info(f"WebSocket client {remote_addr_str} connected for '{eye_type}'. PC_ID: {pc_id}.")

    if glib_main_loop and glib_main_loop.is_running():
        GLib.idle_add(gst_thread_manage_pipeline, ws, pc_id, eye_type, "create")
    else:
        logger.error(f"[{pc_id}] GLib loop not running for {eye_type}. Closing WS.");
        PEER_CONTEXTS.pop(ws, None) # Clean up if Gst part fails to start
        await ws.close(); return ws

    try:
        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                # Re-fetch context on each message using ws as key
                context = PEER_CONTEXTS.get(ws)
                if not context:
                    logger.warning(f"WS [{pc_id} ({eye_type})]: Msg for unknown/cleaned context. WS might be closing."); break

                # Use pc_id and eye_type from the context associated with this ws
                current_pc_id = context["pc_id"]
                current_eye = context["eye"]   # This is the 'eye_type' for this handler instance

                try:
                    data = json.loads(msg.data)
                    logger.info(f"WS [{current_pc_id} ({current_eye})] recv: {data.get('type', 'Unknown')}")
                except json.JSONDecodeError:
                    logger.warning(f"WS [{current_pc_id}]: non-JSON: {msg.data[:60]}"); continue

                webrtc_el = context.get("webrtcbin")
                if not webrtc_el: # This can happen if GStreamer pipeline is still being created
                    logger.warning(f"[{current_pc_id} ({current_eye})]: No webrtcbin in context yet. Ignoring msg '{data.get('type')}'."); continue

                client_id_from_msg = data.get("from_id", "UnknownClient")
                # Client messages should also contain 'eye' to ensure they are routed correctly,
                # though this handler is already specific to an eye by its path.
                msg_eye = data.get("eye")
                if msg_eye and msg_eye != current_eye:
                    logger.warning(f"Msg for eye '{msg_eye}' on WS for '{current_eye}'. Ignoring."); continue

                if data["type"] == "answer":
                    sdp = data.get("sdp");
                    if not sdp: logger.warning(f"[{current_pc_id}]: Answer no sdp."); continue
                    # Pass current_pc_id, sdp, and the specific webrtc_el to the closure
                    def _task_set_ans_ws_closure(local_webrtc_el, sdp_text_ref, local_pc_id_ref, local_ws_ref):
                        def _task_set_ans_ws_actual():
                            # Re-check context using the original ws_client in GLib thread
                            ctx_chk = PEER_CONTEXTS.get(local_ws_ref)
                            if not ctx_chk or ctx_chk.get('webrtcbin') != local_webrtc_el:
                                logger.warning(f"GstThread [{local_pc_id_ref}]: Context/webrtcbin stale for set_remote_answer. Aborting."); return False
                            try:
                                _, sdp_m = GstSdp.SDPMessage.new_from_text(sdp_text_ref)
                                ans_d = GstWebRTC.WebRTCSessionDescription.new(GstWebRTC.WebRTCSDPType.ANSWER, sdp_m)
                                p_o = Gst.Promise.new(); local_webrtc_el.emit("set-remote-description", ans_d, p_o); p_o.interrupt()
                                logger.info(f"GstThread [{local_pc_id_ref}]: 'set-remote-description' (Answer) emitted.")
                            except Exception as e_ta: logger.error(f"GstThread [{local_pc_id_ref}] Err set remote Ans: {e_ta}")
                            return False
                        return _task_set_ans_ws_actual
                    GLib.idle_add(_task_set_ans_ws_closure(webrtc_el, sdp, current_pc_id, ws)) # Pass ws

                elif data["type"] == "ice":
                    cand_i = data.get("candidate");
                    if not cand_i: logger.warning(f"[{current_pc_id}]: ICE no candidate field."); continue
                    cand_s, mline_i = cand_i.get("candidate"), cand_i.get("sdpMLineIndex")
                    if cand_s is not None and mline_i is not None:
                        def _task_add_ice_ws_closure(local_webrtc_el, local_mline_i, local_cand_s, local_pc_id_ref, local_ws_ref):
                            def _task_add_ice_ws_actual():
                                ctx_chk = PEER_CONTEXTS.get(local_ws_ref)
                                if not ctx_chk or ctx_chk.get('webrtcbin') != local_webrtc_el:
                                    logger.warning(f"GstThread [{local_pc_id_ref}]: Context/webrtcbin stale for add_ice. Aborting."); return False
                                try: local_webrtc_el.emit("add-ice-candidate", local_mline_i, local_cand_s)
                                except Exception as e_ti: logger.error(f"GstThread [{local_pc_id_ref}] Err add ICE: {e_ti}")
                                return False
                            return _task_add_ice_ws_actual
                        GLib.idle_add(_task_add_ice_ws_closure(webrtc_el, mline_i, cand_s, current_pc_id, ws)) # Pass ws
            elif msg.type in (WSMsgType.ERROR, WSMsgType.CLOSED): break
        logger.info(f"WS msg loop ended for {pc_id} ({eye_type}). WS closed: {ws.closed}")
    except Exception as e: logger.error(f"WS handler loop error for {pc_id} ({eye_type}): {e}", exc_info=True)
    finally:
        logger.info(f"WS client {pc_id} ({eye_type}) cleaning up.")
        # gst_thread_manage_pipeline will use ws to find the context and pop it
        if glib_main_loop and glib_main_loop.is_running():
            GLib.idle_add(gst_thread_manage_pipeline, ws, pc_id, eye_type, "destroy")
        else: PEER_CONTEXTS.pop(ws, None) # If GLoop stopped, pop using ws as key
    return ws
# === END OF MODIFIED websocket_handler FUNCTION ===

async def on_aiohttp_startup(app: web.Application): # Identical
    global gstreamer_thread, main_asyncio_loop_ref; main_asyncio_loop_ref = asyncio.get_running_loop()
    logger.info("MainThread: Starting GStreamer main loop thread.");
    gstreamer_thread = threading.Thread(target=gstreamer_main_loop_thread_runner, daemon=True, name="GStreamerThread"); gstreamer_thread.start()

async def on_aiohttp_cleanup(app: web.Application): # Identical
    logger.info("MainThread: App cleanup. Stopping GStreamer...")
    active_ws_clients = list(PEER_CONTEXTS.keys()) # These are ws_client objects
    for ws_client_to_clean in active_ws_clients:
        context_data = PEER_CONTEXTS.get(ws_client_to_clean)
        if context_data:
            pc_id_to_stop, eye_to_stop = context_data.get("pc_id"), context_data.get("eye")
            if glib_main_loop and glib_main_loop.is_running():
                # Pass ws_client_to_clean as the key for PEER_CONTEXTS.pop in destroy action
                GLib.idle_add(gst_thread_manage_pipeline, ws_client_to_clean, pc_id_to_stop, eye_to_stop, "destroy")
    if glib_main_loop and glib_main_loop.is_running():
        await asyncio.sleep(0.3); GLib.idle_add(glib_main_loop.quit)
    if gstreamer_thread and gstreamer_thread.is_alive(): gstreamer_thread.join(timeout=5.0)
    # Close any WebSockets that might still be in PEER_CONTEXTS (keyed by ws object)
    for ws_obj_final in list(PEER_CONTEXTS.keys()): # ws_obj_final is the ws_client
        if not ws_obj_final.closed: await ws_obj_final.close(code=1000)
    PEER_CONTEXTS.clear()
    logger.info("MainThread: App cleanup finished.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GStreamer Dual WebRTC Sender (Direct H.264, No Crop)")
    parser.add_argument("--left-cam-dev", default=DEFAULT_LEFT_CAM_DEVICE)
    parser.add_argument("--right-cam-dev", default=DEFAULT_RIGHT_CAM_DEVICE)
    parser.add_argument("--width", type=int, default=DEFAULT_VIDEO_WIDTH)
    parser.add_argument("--height", type=int, default=DEFAULT_VIDEO_HEIGHT)
    parser.add_argument("--fps", type=int, default=DEFAULT_VIDEO_FPS)
    parser.add_argument("--host", default=DEFAULT_HTTP_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_HTTP_PORT)
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--gst-debug", default=None)
    args = parser.parse_args()

    CAM_DEVICES["left"], CAM_DEVICES["right"] = args.left_cam_dev, args.right_cam_dev
    VIDEO_WIDTH_ACTUAL, VIDEO_HEIGHT_ACTUAL, VIDEO_FPS_CURRENT = args.width, args.height, args.fps
    STUN_SERVER_URL_GLOBAL = DEFAULT_STUN_SERVER_URL
    VIDEO_CAPS_FROM_CAMERA = VIDEO_CAPS_FROM_CAMERA_TEMPLATE.format(width=VIDEO_WIDTH_ACTUAL, height=VIDEO_HEIGHT_ACTUAL, fps=VIDEO_FPS_CURRENT)

    log_level = logging.DEBUG if args.verbose else logging.INFO
    logging.basicConfig(level=log_level, format='%(asctime)s %(levelname)-8s %(name)-25s Thread:%(threadName)-15s Func:%(funcName)-30s Line:%(lineno)-4d MSG: %(message)s')
    if args.gst_debug: os.environ["GST_DEBUG"] = args.gst_debug
    elif "GST_DEBUG" not in os.environ: os.environ["GST_DEBUG"] = DEFAULT_GST_DEBUG_LEVEL
    logger.info(f"Using GStreamer debug level: {os.environ['GST_DEBUG']}")

    app = web.Application()
    app.on_startup.append(on_aiohttp_startup); app.on_cleanup.append(on_aiohttp_cleanup)
    app.router.add_get("/", lambda r: web.FileResponse(os.path.join(ROOT, 'index.html')))
    app.router.add_get("/ws_left", websocket_handler); app.router.add_get("/ws_right", websocket_handler)
    logger.info(f"Starting server: http://{args.host}:{args.port}. Left:{CAM_DEVICES['left']}, Right:{CAM_DEVICES['right']}. Sending H.264 at:{VIDEO_WIDTH_ACTUAL}x{VIDEO_HEIGHT_ACTUAL}@{VIDEO_FPS_CURRENT}fps.")
    try: web.run_app(app, host=args.host, port=args.port, access_log=None)
    except KeyboardInterrupt: logger.info("Server shutting down...")
    finally:
        if glib_main_loop and glib_main_loop.is_running(): GLib.idle_add(glib_main_loop.quit)
        if gstreamer_thread and gstreamer_thread.is_alive(): gstreamer_thread.join(timeout=2)
        logger.info("Application exited.")