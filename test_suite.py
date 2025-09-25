import pyaudio
import argparse
import asyncio
import aiohttp
import json
import os
import sys
import wave
import websockets
import numpy as np
import uuid
import subprocess

from datetime import datetime
from webhook_sender import WebhookSender

startTime = datetime.now()

all_mic_data = []
all_transcripts = []

FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 16000
CHUNK = 8000

audio_queue = asyncio.Queue()

# Dual audio capture variables
mic_stream = None
system_stream = None
dual_audio_enabled = False

# Mimic sending a real-time stream by sending this many seconds of audio at a time.
# Used for file "streaming" only.
REALTIME_RESOLUTION = 0.250

subtitle_line_counter = 0


def list_audio_devices():
    """List all available audio devices."""
    audio = pyaudio.PyAudio()
    print("\n🎤 Available Audio Devices:")
    print("=" * 50)
    
    for i in range(audio.get_device_count()):
        device_info = audio.get_device_info_by_index(i)
        device_type = []
        if device_info['maxInputChannels'] > 0:
            device_type.append("INPUT")
        if device_info['maxOutputChannels'] > 0:
            device_type.append("OUTPUT")
        
        print(f"Device {i}: {device_info['name']}")
        print(f"  Type: {' & '.join(device_type)}")
        print(f"  Max Input Channels: {device_info['maxInputChannels']}")
        print(f"  Default Sample Rate: {device_info['defaultSampleRate']}")
        print("-" * 30)
    
    audio.terminate()
    print("=" * 50)


def get_system_audio_device():
    """Try to find the default system audio device automatically."""
    audio = pyaudio.PyAudio()
    
    try:
        # First, try to get the default system output device that can be used as input
        # This works with Windows WASAPI loopback
        default_output_info = audio.get_default_output_device_info()
        default_output_name = default_output_info['name']
        
        # Look for the same device but with input capabilities (loopback)
        for i in range(audio.get_device_count()):
            device_info = audio.get_device_info_by_index(i)
            if device_info['maxInputChannels'] > 0:
                device_name = device_info['name']
                
                # Check if this input device corresponds to the default output
                if default_output_name.lower() in device_name.lower() and any(
                    keyword in device_name.lower() 
                    for keyword in ["stereo mix", "what u hear", "wave out mix", "loopback", "speakers"]
                ):
                    audio.terminate()
                    return i
        
        # Fallback: Common names for system loopback devices
        loopback_names = [
            "stereo mix", "what u hear", "wave out mix", "loopback",
            "speakers", "system audio", "desktop audio", default_output_name.lower()
        ]
        
        for i in range(audio.get_device_count()):
            device_info = audio.get_device_info_by_index(i)
            if device_info['maxInputChannels'] > 0:
                device_name = device_info['name'].lower()
                for loopback_name in loopback_names:
                    if loopback_name in device_name:
                        audio.terminate()
                        return i
                        
    except Exception as e:
        print(f"⚠️  Error detecting default audio device: {e}")
    
    audio.terminate()
    return None


def get_default_microphone_device():
    """Get the default microphone device."""
    audio = pyaudio.PyAudio()
    
    try:
        default_input_info = audio.get_default_input_device_info()
        default_device_index = default_input_info['index']
        audio.terminate()
        return default_device_index
    except Exception as e:
        print(f"⚠️  Error getting default microphone: {e}")
        audio.terminate()
        return None


def subtitle_time_formatter(seconds, separator):
    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    secs = int(seconds % 60)
    millis = int((seconds - int(seconds)) * 1000)
    return f"{hours:02}:{minutes:02}:{secs:02}{separator}{millis:03}"


def subtitle_formatter(response, format):
    global subtitle_line_counter
    subtitle_line_counter += 1

    start = response["start"]
    end = start + response["duration"]
    transcript = response.get("channel", {}).get("alternatives", [{}])[0].get("transcript", "")

    separator = "," if format == "srt" else '.'
    prefix = "- " if format == "vtt" else ""
    subtitle_string = (
        f"{subtitle_line_counter}\n"
        f"{subtitle_time_formatter(start, separator)} --> "
        f"{subtitle_time_formatter(end, separator)}\n"
        f"{prefix}{transcript}\n\n"
    )

    return subtitle_string


# Used for microphone streaming only.
def mic_callback(input_data, frame_count, time_info, status_flag):
    if dual_audio_enabled and system_stream:
        try:
            # Read system audio data
            system_data = system_stream.read(frame_count, exception_on_overflow=False)
            mic_audio = np.frombuffer(input_data, dtype=np.int16)
            sys_audio = np.frombuffer(system_data, dtype=np.int16)

            # If system audio is stereo, convert to mono by averaging channels
            if sys_audio.ndim == 1 and len(sys_audio) >= 2 * len(mic_audio):
                try:
                    sys_audio = sys_audio.reshape(-1, 2)
                    sys_audio = np.mean(sys_audio, axis=1).astype(np.int16)
                except Exception as e:
                    print(f"⚠️  Error reshaping system audio: {e}")

            # Ensure both arrays have the same length
            min_length = min(len(mic_audio), len(sys_audio))
            mic_audio = mic_audio[:min_length]
            sys_audio = sys_audio[:min_length]

            # Mix the audio: average the two sources to prevent clipping
            mixed_audio = ((mic_audio.astype(np.int32) + sys_audio.astype(np.int32)) // 2).astype(np.int16)
            mixed_data = mixed_audio.tobytes()
            audio_queue.put_nowait(mixed_data)
        except Exception as e:
            print(f"⚠️  Error mixing audio streams: {e}")
            # Fallback to microphone only
            audio_queue.put_nowait(input_data)
    else:
        audio_queue.put_nowait(input_data)
    return (input_data, pyaudio.paContinue)


async def run(key, method, format, **kwargs):
    webhook_sender = None
    session_uuid = kwargs.get("session_uuid")
    if kwargs.get("webhook_url"):
        webhook_sender = WebhookSender(kwargs["webhook_url"])
        # Use o UUID recebido, ou gere um novo se não vier
        if session_uuid:
            webhook_sender.set_uuid(session_uuid)
        else:
            webhook_sender.set_uuid(str(uuid.uuid4()))

    deepgram_url = f'{kwargs["host"]}/v1/listen?punctuate=true&language=pt-PT'
    if kwargs["model"]:
        deepgram_url += f"&model={kwargs['model']}"

    if kwargs["tier"]:
        deepgram_url += f"&tier={kwargs['tier']}"

    if method == "mic":
        deepgram_url += "&encoding=linear16&sample_rate=16000"

    elif method == "wav":
        data = kwargs["data"]
        deepgram_url += f'&channels={kwargs["channels"]}&sample_rate={kwargs["sample_rate"]}&encoding=linear16'

    # Connect to the real-time streaming endpoint, attaching our credentials.
    async with websockets.connect(
        deepgram_url, extra_headers={"Authorization": "Token {}".format(key)}
    ) as ws:
        print(f'ℹ️  Request ID: {ws.response_headers.get("dg-request-id")}')
        if kwargs["model"]:
            print(f'ℹ️  Model: {kwargs["model"]}')
        if kwargs["tier"]:
            print(f'ℹ️  Tier: {kwargs["tier"]}')
        print("🟢 (1/5) Successfully opened Deepgram streaming connection")

        async def sender(ws):
            print(
                f'🟢 (2/5) Ready to stream {method if (method == "mic" or method == "url") else kwargs["filepath"]} audio to Deepgram{". Speak into your microphone to transcribe." if method == "mic" else ""}'
            )

            if method == "mic":
                try:
                    while True:
                        mic_data = await audio_queue.get()
                        all_mic_data.append(mic_data)
                        await ws.send(mic_data)
                except websockets.exceptions.ConnectionClosedOK:
                    await ws.send(json.dumps({"type": "CloseStream"}))
                    print(
                        "🟢 (5/5) Successfully closed Deepgram connection, waiting for final transcripts if necessary"
                    )

                except Exception as e:
                    print(f"Error while sending: {str(e)}")
                    raise

            elif method == "url":
                # Listen for the connection to open and send streaming audio from the URL to Deepgram
                async with aiohttp.ClientSession() as session:
                    async with session.get(kwargs["url"]) as audio:
                        while True:
                            remote_url_data = await audio.content.readany()
                            await ws.send(remote_url_data)

                            # If no data is being sent from the live stream, then break out of the loop.
                            if not remote_url_data:
                                break

            elif method == "wav":
                nonlocal data
                # How many bytes are contained in one second of audio?
                byte_rate = (
                    kwargs["sample_width"] * kwargs["sample_rate"] * kwargs["channels"]
                )
                # How many bytes are in `REALTIME_RESOLUTION` seconds of audio?
                chunk_size = int(byte_rate * REALTIME_RESOLUTION)

                try:
                    while len(data):
                        chunk, data = data[:chunk_size], data[chunk_size:]
                        # Mimic real-time by waiting `REALTIME_RESOLUTION` seconds
                        # before the next packet.
                        await asyncio.sleep(REALTIME_RESOLUTION)
                        # Send the data
                        await ws.send(chunk)

                    await ws.send(json.dumps({"type": "CloseStream"}))
                    print(
                        "🟢 (5/5) Successfully closed Deepgram connection, waiting for final transcripts if necessary"
                    )
                except Exception as e:
                    print(f"🔴 ERROR: Something happened while sending, {e}")
                    raise e

            return

        async def receiver(ws):
            """Print out the messages received from the server."""
            first_message = True
            first_transcript = True
            transcript = ""

            async for msg in ws:
                res = json.loads(msg)
                if first_message:
                    print(
                        "🟢 (3/5) Successfully receiving Deepgram messages, waiting for finalized transcription..."
                    )
                    first_message = False
                try:
                    # handle local server messages
                    if res.get("msg"):
                        print(res["msg"])
                    if res.get("is_final"):
                        transcript = (
                            res.get("channel", {})
                            .get("alternatives", [{}])[0]
                            .get("transcript", "")
                        )
                        if kwargs["timestamps"]:
                            words = res.get("channel", {}).get("alternatives", [{}])[0].get("words", [])
                            start = words[0]["start"] if words else None
                            end = words[-1]["end"] if words else None
                            transcript += " [{} - {}]".format(start, end) if (start and end) else ""
                        if transcript != "":
                            if first_transcript:
                                print("🟢 (4/5) Began receiving transcription")
                                # if using webvtt, print out header
                                if format == "vtt":
                                    print("WEBVTT\n")
                                first_transcript = False
                            if format == "vtt" or format == "srt":
                                transcript = subtitle_formatter(res, format)
                            print(transcript)
                            all_transcripts.append(transcript)
                            
                            # Add transcript to webhook buffer
                            if webhook_sender and format == "text":
                                webhook_sender.add_transcript(transcript)

                        # if using the microphone, close stream if user says "goodbye"
                        if method == "mic" and "goodbye" in transcript.lower():
                            await ws.send(json.dumps({"type": "CloseStream"}))
                            print(
                                "🟢 (5/5) Successfully closed Deepgram connection, waiting for final transcripts if necessary"
                            )

                    # handle end of stream
                    if res.get("created"):
                        # save subtitle data if specified
                        if format == "vtt" or format == "srt":
                            data_dir = os.path.abspath(
                                os.path.join(os.path.curdir, "data")
                            )
                            if not os.path.exists(data_dir):
                                os.makedirs(data_dir)

                            transcript_file_path = os.path.abspath(
                                os.path.join(
                                    data_dir,
                                    f"{startTime.strftime('%Y%m%d%H%M')}.{format}",
                                )
                            )
                            with open(transcript_file_path, "w") as f:
                                f.write("".join(all_transcripts))
                            print(f"🟢 Subtitles saved to {transcript_file_path}")

                            # also save mic data if we were live streaming audio
                            # otherwise the wav file will already be saved to disk
                            if method == "mic":
                                wave_file_path = os.path.abspath(
                                    os.path.join(
                                        data_dir,
                                        f"{startTime.strftime('%Y%m%d%H%M')}.wav",
                                    )
                                )
                                wave_file = wave.open(wave_file_path, "wb")
                                wave_file.setnchannels(CHANNELS)
                                wave_file.setsampwidth(SAMPLE_SIZE)
                                wave_file.setframerate(RATE)
                                wave_file.writeframes(b"".join(all_mic_data))
                                wave_file.close()
                                print(f"🟢 Mic audio saved to {wave_file_path}")

                        print(
                            f'🟢 Request finished with a duration of {res["duration"]} seconds. Exiting!'
                        )
                        # Stop webhook sender
                        if webhook_sender:
                            webhook_sender.stop()
                            # Send final webhook with remaining transcripts
                            await webhook_sender.send_webhook()
                except KeyError:
                    print(f"🔴 ERROR: Received unexpected API response! {msg}")

        # Set up microphone if streaming from mic
        async def microphone():
            global mic_stream, system_stream, dual_audio_enabled
            
            audio = pyaudio.PyAudio()
            
            # Set up microphone stream
            mic_device = kwargs.get("mic_device")
            try:
                mic_stream = audio.open(
                    format=FORMAT,
                    channels=CHANNELS,
                    rate=RATE,
                    input=True,
                    input_device_index=mic_device,
                    frames_per_buffer=CHUNK,
                    stream_callback=mic_callback,
                )
                print(f"🎤 Microphone stream opened on device {mic_device if mic_device else 'default'}")
            except Exception as e:
                print(f"🔴 Error opening microphone: {e}")
                return

            # Set up system audio stream if specified
            system_device = kwargs.get("system_device")
            if system_device is not None:
                try:
                    device_info = audio.get_device_info_by_index(system_device)
                    # Use 2 channels if available, else fallback to 1
                    device_channels = 2 if device_info['maxInputChannels'] >= 2 else 1
                    system_stream = audio.open(
                        format=FORMAT,
                        channels=device_channels,
                        rate=RATE,
                        input=True,
                        input_device_index=system_device,
                        frames_per_buffer=CHUNK,
                    )
                    dual_audio_enabled = True
                    device_name = device_info['name']
                    print(f"🔊 System audio stream opened: {device_name} (device {system_device}, {device_channels} channels)")
                    print("🎵 Dual audio mode enabled - mixing microphone and system audio")
                except Exception as e:
                    print(f"⚠️  Could not open system audio device {system_device}: {e}")
                    print("📢 Continuing with microphone only")
                    dual_audio_enabled = False

            mic_stream.start_stream()

            global SAMPLE_SIZE
            SAMPLE_SIZE = audio.get_sample_size(FORMAT)

            while mic_stream.is_active():
                await asyncio.sleep(0.1)

            mic_stream.stop_stream()
            mic_stream.close()
            
            if system_stream:
                system_stream.stop_stream()
                system_stream.close()

        functions = [
            asyncio.ensure_future(sender(ws)),
            asyncio.ensure_future(receiver(ws)),
        ]

        if method == "mic":
            functions.append(asyncio.ensure_future(microphone()))
            
        # Start webhook sender if configured
        if webhook_sender:
            functions.append(asyncio.ensure_future(webhook_sender.start_periodic_sending()))

        await asyncio.gather(*functions)


def validate_input(input):
    if input.lower().startswith("mic"):
        return input

    elif input.lower().endswith("wav"):
        if os.path.exists(input):
            return input

    elif input.lower().startswith("http"):
        return input

    raise argparse.ArgumentTypeError(
        f'{input} is an invalid input. Please enter the path to a WAV file, a valid stream URL, or "mic" to stream from your microphone.'
    )


def validate_format(format):
    if (
        format.lower() == ("text")
        or format.lower() == ("vtt")
        or format.lower() == ("srt")
    ):
        return format

    raise argparse.ArgumentTypeError(
        f'{format} is invalid. Please enter "text", "vtt", or "srt".'
    )

def validate_dg_host(dg_host):
    if (
        # Check that the host is a websocket URL
        dg_host.startswith("wss://")
        or dg_host.startswith("ws://")
    ):
        # Trim trailing slash if necessary
        if dg_host[-1] == '/':
            return dg_host[:-1]
        return dg_host 

    raise argparse.ArgumentTypeError(
            f'{dg_host} is invalid. Please provide a WebSocket URL in the format "{{wss|ws}}://hostname[:port]".'
    )

def parse_args():
    """Parses the command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Submits data to the real-time streaming endpoint."
    )
    parser.add_argument(
        "-k", "--key", required=True, help="YOUR_DEEPGRAM_API_KEY (authorization)"
    )
    parser.add_argument(
        "-i",
        "--input",
        help='Input to stream to Deepgram. Can be "mic" to stream from your microphone (requires pyaudio), the path to a WAV file, or the URL to a direct audio stream. Defaults to the included file preamble.wav',
        nargs="?",
        const=1,
        default="preamble.wav",
        type=validate_input,
    )
    parser.add_argument(
        "-m",
        "--model",
        help='Which model to make your request against. Defaults to none specified. See https://developers.deepgram.com/docs/models-overview for all model options.',
        nargs="?",
        const="",
        default="general",
    )
    parser.add_argument(
        "-t",
        "--tier",
        help='Which model tier to make your request against. Defaults to none specified. See https://developers.deepgram.com/docs/tier for all tier options.',
        nargs="?",
        const="",
        default="",
    )
    parser.add_argument(
        "-ts",
        "--timestamps",
        help='Whether to include timestamps in the printed streaming transcript. Defaults to False.',
        nargs="?",
        const=1,
        default=False,
    )
    parser.add_argument(
        "-f",
        "--format",
        help='Format for output. Can be "text" to return plain text, "VTT", or "SRT". If set to VTT or SRT, the audio file and subtitle file will be saved to the data/ directory. Defaults to "text".',
        nargs="?",
        const=1,
        default="text",
        type=validate_format,
    )
    #Parse the host
    parser.add_argument(
        "--host",
        help='Point the test suite at a specific Deepgram URL (useful for on-prem deployments). Takes "{{wss|ws}}://hostname[:port]" as its value. Defaults to "wss://api.deepgram.com".',
        nargs="?",
        const=1,
        default="wss://api.deepgram.com",
        type=validate_dg_host,
    )
    parser.add_argument(
        "--webhook-url",
        help='URL to send webhook with transcripts every minute. If not provided, webhook will not be sent.',
        nargs="?",
        const="",
        default="",
    )
    parser.add_argument(
        "--list-devices",
        help='List all available audio devices and exit.',
        action="store_true",
    )
    parser.add_argument(
        "--mic-device",
        help='Device index for microphone input. Use --list-devices to see available devices.',
        type=int,
        default=None,
    )
    parser.add_argument(
        "--system-device",
        help='Device index for system audio input (loopback). Use --list-devices to see available devices.',
        type=int,
        default=None,
    )
    parser.add_argument(
        "--auto-system",
        help='Automatically try to find and use system loopback device. If not specified, the system will still try to auto-detect by default.',
        action="store_true",
    )
    parser.add_argument(
        "--session-uuid",
        help='UUID da sessão compartilhado entre frontend e backend.',
        type=str,
        default=None,
    )
    return parser.parse_args()


def main():
    """Entrypoint for the example."""
    # Parse the command-line arguments.
    args = parse_args()
    
    # Handle device listing
    if args.list_devices:
        list_audio_devices()
        return 0
    
    input = args.input
    format = args.format.lower()
    host = args.host
    
    # Handle system audio device selection
    system_device = args.system_device
    mic_device = args.mic_device
    
    # Auto-detect default microphone if not specified
    if mic_device is None:
        mic_device = get_default_microphone_device()
        if mic_device is not None:
            print(f"🎤 Using default microphone device: {mic_device}")
    
    # Auto-detect system audio device if not specified or if auto-system is enabled
    if args.auto_system and system_device is None:
        system_device = get_system_audio_device()
        if system_device:
            print(f"🔍 Auto-detected system audio device: {system_device}")
        else:
            print("⚠️  No system loopback device found automatically")
    elif system_device is None and not args.auto_system:
        # Try to auto-detect even if not explicitly requested
        system_device = get_system_audio_device()
        if system_device:
            print(f"🔍 Auto-detected system audio device: {system_device}")
        else:
            print("⚠️  No system loopback device found. Use --list-devices to see available devices.")

    try:
        if input.lower().startswith("mic"):
            asyncio.run(run(
    args.key,
    "mic",
    format,
    model=args.model,
    tier=args.tier,
    host=host,
    timestamps=args.timestamps,
    webhook_url=args.webhook_url,
    mic_device=mic_device,
    system_device=system_device,
    session_uuid=args.session_uuid  # <-- Passe aqui!
))

        elif input.lower().endswith("wav"):
            if os.path.exists(input):
                # Open the audio file.
                with wave.open(input, "rb") as fh:
                    (
                        channels,
                        sample_width,
                        sample_rate,
                        num_samples,
                        _,
                        _,
                    ) = fh.getparams()
                    assert sample_width == 2, "WAV data must be 16-bit."
                    data = fh.readframes(num_samples)
                    asyncio.run(
                        run(
                            args.key,
                            "wav",
                            format,
                            model=args.model,
                            tier=args.tier,
                            data=data,
                            channels=channels,
                            sample_width=sample_width,
                            sample_rate=sample_rate,
                            filepath=args.input,
                            host=host,
                            timestamps=args.timestamps,
                            webhook_url=args.webhook_url,
                        )
                    )
            else:
                raise argparse.ArgumentTypeError(
                    f"🔴 {args.input} is not a valid WAV file."
                )

        elif input.lower().startswith("http"):
            asyncio.run(run(args.key, "url", format, model=args.model, tier=args.tier, url=input, host=host, timestamps=args.timestamps, webhook_url=args.webhook_url))

        else:
            raise argparse.ArgumentTypeError(
                f'🔴 {input} is an invalid input. Please enter the path to a WAV file, a valid stream URL, or "mic" to stream from your microphone.'
            )

    except websockets.exceptions.InvalidStatusCode as e:
        print(f'🔴 ERROR: Could not connect to Deepgram! {e.headers.get("dg-error")}')
        print(
            f'🔴 Please contact Deepgram Support (developers@deepgram.com) with request ID {e.headers.get("dg-request-id")}'
        )
        return
    except websockets.exceptions.ConnectionClosedError as e:
        error_description = f"Unknown websocket error."
        print(
            f"🔴 ERROR: Deepgram connection unexpectedly closed with code {e.code} and payload {e.reason}"
        )

        if e.reason == "DATA-0000":
            error_description = "The payload cannot be decoded as audio. It is either not audio data or is a codec unsupported by Deepgram."
        elif e.reason == "NET-0000":
            error_description = "The service has not transmitted a Text frame to the client within the timeout window. This may indicate an issue internally in Deepgram's systems or could be due to Deepgram not receiving enough audio data to transcribe a frame."
        elif e.reason == "NET-0001":
            error_description = "The service has not received a Binary frame from the client within the timeout window. This may indicate an internal issue in Deepgram's systems, the client's systems, or the network connecting them."

        print(f"🔴 {error_description}")
        # TODO: update with link to streaming troubleshooting page once available
        # print(f'🔴 Refer to our troubleshooting suggestions: ')
        print(
            f"🔴 Please contact Deepgram Support (developers@deepgram.com) with the request ID listed above."
        )
        return

    except websockets.exceptions.ConnectionClosedOK:
        return

    except Exception as e:
        print(f"🔴 ERROR: Something went wrong! {e}")
        return


if __name__ == "__main__":
    sys.exit(main() or 0)
