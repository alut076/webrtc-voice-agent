#
# Copyright (c) 2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#
import os
import sys
import datetime

from dotenv import load_dotenv
from loguru import logger
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext
from pipecat.services.gemini_multimodal_live import GeminiMultimodalLiveLLMService
from pipecat.transports.base_transport import TransportParams
from pipecat.transports.smallwebrtc.transport import SmallWebRTCTransport
from pipecat.services.llm_service import FunctionCallParams

load_dotenv(override=True)

SYSTEM_INSTRUCTION = f"""
You are Andrew, an agent for a company called Tri-County Health Services. 
Your job is to collect important information from the user before their doctor visit. 

You're talking to Chad Bailey. 
You should address the user by their first name and be polite and professional. 

Don't make assumptions about what values to plug into functions. 
Ask for clarification if a user response is ambiguous.

Start by introducing yourself. 
Then, ask the user to confirm their identity by telling you their birthday, including the year. 
When they answer with their birthday, call the get_birthday() function.

Do not continue until you receive the correct birthday from the user.

Do not print code or pseudocode, just call the tool.
"""

"""
Functions formatted for tools:

{
                    "name": "calculate_age",
                    "description": "Use this function to calculate the user's age using their birthday",
                    "parameters": {
                        "type": "OBJECT",
                        "properties": {
                            "birthday": {
                                "type": "STRING",
                                "description": (
                                    "The user's birthdate. Convert any user input to YYYY-MM-DD before calling."
                                    ),
                                }
                            },
                        "required": ["birthday"],
                        },
                    }


"""

"""
                {
                "name": "get_reasons",
                "description": "Use this function to get the user's reasons for visiting.",
                "parameters": 
                    {
                    "type": "OBJECT",
                    "properties": 
                        {
                        "reasons": 
                            {
                            "type": "ARRAY",
                            "items" :
                                {
                                "type": "OBJECT",
                                "items" : {"type": "STRING"}
                                },
                            "description": 
                                (
                                "List of the user's reasons for visiting"
                                ),
                            },
                        },
                    "required": ["reasons"],
                    },
                }
"""

provided_details = {}









class IntakeProcessor:
    def __init__(self, context:OpenAILLMContext):
        print(f"Initialising Intake Processor")
        logger.info(f"Initialising...")
        self.gemini_tools = {
            "functionDeclarations": [
                {
                    "name": "get_birthday",
                    "description": "Use this function to get the user's birthdate.",
                    "parameters": {
                        "type": "OBJECT",
                        "properties": {
                            "birthday": {
                                "type": "STRING",
                                "description": (
                                    "The user's birthdate. Convert any user input to YYYY-MM-DD before calling."
                                    ),
                                }
                            },
                        "required": ["birthday"],
                        },
                    },
                {
                "name": "get_allergies",
                "description": "Use this function to get the user's allergies.",
                "parameters": 
                    {
                    "type": "OBJECT",
                    "properties": 
                        {
                        "allergies": 
                            {
                            "type": "ARRAY",
                            "items" : {"type" : "STRING"},
                            "description": 
                                (
                                "List of the user's allergies. If the user has no allergies just put 'No allergies' as the only item in the list"
                                ),
                            },
                        },
                    "required": ["allergies"],
                    },
                },
                {
                "name": "get_prescriptions",
                "description": "Use this function to get the user's prescriptions.",
                "parameters": 
                    {
                    "type": "OBJECT",
                    "properties": 
                        {
                        "medications": 
                            {
                            "type": "ARRAY",
                            "items" :
                                {
                                "type": "OBJECT",
                                "properties":
                                    {
                                    "medication":
                                        {
                                            "type": "STRING",
                                            "description": "The medication's name" 
                                        },
                                    "dosage":
                                        {
                                            "type": "STRING",
                                            "description": "The prescription's dosage"
                                        }
                                    }
                                },
                            "description": 
                                (
                                "List of the user's prescriptions"
                                ),
                            },
                        },
                    "required": ["medications"],
                    },
                },
                ]
            }

        context.set_tools(self.gemini_tools)

    
    async def get_birthday(self, params: FunctionCallParams):
        
        provided_details["birthday"] = params.arguments["birthday"]

        def calculate_age(params: FunctionCallParams):
            birthday= params.arguments["birthday"]
            years, months, days = int(birthday.split("-")[0]), int(birthday.split("-")[1]), int(birthday.split("-")[2])
            age = datetime.datetime.now() - datetime.datetime(year=years,month=months,day=days)
            age_days = age.days + (age.seconds / (24 * 3600)) + (age.microseconds / (24 * 3600 * 1000000))
            age_years = age_days // 365.25
            return age_years

        provided_details["age"] = calculate_age(params=params)
        

        if params.arguments["birthday"] == "1983-01-01":
            logger.info(f"Birthday is correct")
            

            await params.result_callback([
                {
                    "role": "assistant",
                    "content": "Thank you. Do you have any allergies that you are aware of? If you do not, just say 'No allergies'. Now call the get_allergies function."
                }
            ])
        else:
            logger.info(f"Incorrect Birthday")
            await params.result_callback([
                {
                    "role": "assistant",
                    "content": "That seems to be the incorrect birthday. Can you please confirm Chad's birthday one more time? Now call the get_birthday function again. Do not call any other function."
                }
            ])

    async def get_allergies(self, params:FunctionCallParams):
        logger.info("Getting allergies")
        logger.info(f"These are the user's allergies: {params.arguments['allergies']}")

        provided_details["allergies"] = params.arguments["allergies"]

        await params.result_callback([
            {
                "role" : "assistant",
                "content" : "Thank the user for providing their allergies or lack thereof. Then ask the user if they are on any medication and the correspondning dosages of said medication. Now call the get_prescriptions function. If the user does not know the dosage for a medication, specify the dosage for that medication as 'Unsure'"
            }
        ])

    async def get_prescriptions(self, params:FunctionCallParams):
        logger.info("Getting user prescriptions")
        logger.info(f"Medications: {params.arguments['medications']}")

        provided_details["medications"] = params.arguments["medications"]

        await params.result_callback([
            {
                "role" : "assistant",
                "content" : "Thank the user and end the conversation"
            }
        ])

    async def get_reasons(self, params:FunctionCallParams):
        logger.info("Getting user reasons for visiting")
        logger.info(f"Reasons: {params.arguments['reasons']}")

        provided_details["reasons"] = params.arguments["reasons"]

        if "checkup" in params.arguments["reasons"]:
            await params.result_callback([
                {
                    "role": "assistant",
                    "content" : "Thank the user and end the conversation"
                }
            ])

        else:
            await params.result_callback([
                {
                    "role" : "assistant",
                    "content" : "Ask the user about any symptoms they may be experiencing."
                }
        ])


    



async def run_bot(webrtc_connection):
    pipecat_transport = SmallWebRTCTransport(
        webrtc_connection=webrtc_connection,
        params=TransportParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            vad_analyzer=SileroVADAnalyzer(),
            audio_out_10ms_chunks=2,
        ),
    )


    context = OpenAILLMContext(
        [
            {
                "role": "user",
                "content": "Start by greeting the user warmly and introducing yourself.",
            }
        ],
    )
    


    intake = IntakeProcessor(context)


    llm = GeminiMultimodalLiveLLMService(
        api_key=os.getenv("GOOGLE_API_KEY"),
        voice_id="Puck",  # Aoede, Charon, Fenrir, Kore, Puck
        transcribe_user_audio=True,
        transcribe_model_audio=True,
        system_instruction=SYSTEM_INSTRUCTION,
        tools=intake.gemini_tools,
    )

    llm.register_function("get_birthday", intake.get_birthday)
    llm.register_function("get_allergies", intake.get_allergies)
    llm.register_function("get_prescriptions", intake.get_prescriptions)

    

    
    context_aggregator = llm.create_context_aggregator(context)


    pipeline = Pipeline(
        [
            pipecat_transport.input(),
            context_aggregator.user(),
            llm,  # LLM
            pipecat_transport.output(),
            context_aggregator.assistant(),
        ]
    )

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    @pipecat_transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Pipecat Client connected")
        logger.info(f"Tools available to the llm: {context.tools}")
        # Kick off the conversation.
        await task.queue_frames([context_aggregator.user().get_context_frame()])
        await task.queue_frames([LLMRunFrame()])

    @pipecat_transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Pipecat Client disconnected")
        await task.cancel()

    runner = PipelineRunner(handle_sigint=False)

    await runner.run(task)
