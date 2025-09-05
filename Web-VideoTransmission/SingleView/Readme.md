Execution steps

cd ~/264 
source .venv_final/bin/activate
unset PKG_CONFIG_PATH GI_TYPELIB_PATH GST_PLUGIN_PATH LD_LIBRARY_PATH PYTHONPATH
python3 gstreamer_webrtc_sender.py --port 8080 --verbose --cam-device /dev/video0 --width 3840 --height 2160 --fps 60 