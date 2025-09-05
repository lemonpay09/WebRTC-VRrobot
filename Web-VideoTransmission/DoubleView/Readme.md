Execution steps

cd ~/264 
source .venv_final/bin/activate
unset PKG_CONFIG_PATH GI_TYPELIB_PATH GST_PLUGIN_PATH LD_LIBRARY_PATH PYTHONPATH

python3 gstreamer_webrtc_sender.py \
    --port 8080 \
    --verbose \
    --left-cam-dev /dev/video0 \
    --right-cam-dev /dev/video2 \
    --width 3840 \
    --height 2160 \
    --fps 60 \
    --gst-debug="webrtcbin:3,rtp:2,ice:3,dtls:3,v4l2src:3,h264parse:3,*:1" 