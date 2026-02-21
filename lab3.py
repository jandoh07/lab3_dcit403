import asyncio
from spade.agent import Agent
from spade.behaviour import CyclicBehaviour, FSMBehaviour, State
from spade.message import Message

class FloodSensorAgent(Agent):
    class MonitorBehaviour(CyclicBehaviour):
        async def run(self):
            await asyncio.sleep(5)

            water_level = 3.2
            threshold = 2.5

            if water_level > threshold:
                msg = Message(to="joshua_dcit403@xmpp.jp")
                msg.set_metadata("performative", "inform")
                msg.body = "FloodDetected:ZoneA:HIGH"
                await self.send(msg)
                print("SensorAgent: Flood detected! Alert sent.")

    async def setup(self):
        print("FloodSensorAgent started.")
        self.add_behaviour(self.MonitorBehaviour())


class WaitingState(State):
    async def run(self):
        print("Coordinator: WAITING for flood reports...")
        msg = await self.receive(timeout=10)

        if msg and msg.get_metadata("performative") == "inform":
            print(f"Coordinator: Received alert -> {msg.body}")
            self.set_next_state("ANALYZING")
        else:
            self.set_next_state("WAITING")


class AnalyzingState(State):
    async def run(self):
        print("Coordinator: ANALYZING flood severity...")
        await asyncio.sleep(2)
        self.set_next_state("ASSIGNING")


class AssigningState(State):
    async def run(self):
        print("Coordinator: ASSIGNING rescue task...")

        msg = Message(to="joshua_dcit403@xmpp.jp")
        msg.set_metadata("performative", "request")
        msg.body = "RescueTask:ZoneA"
        await self.send(msg)

        self.set_next_state("MONITORING")


class MonitoringState(State):
    async def run(self):
        print("Coordinator: MONITORING rescue progress...")
        msg = await self.receive(timeout=20)

        if msg and msg.get_metadata("performative") == "inform":
            print(f"Coordinator: Rescue update -> {msg.body}")
            self.set_next_state("WAITING")
        else:
            self.set_next_state("MONITORING")


class CoordinatorAgent(Agent):
    async def setup(self):
        print("CoordinatorAgent started.")

        fsm = FSMBehaviour()

        fsm.add_state(name="WAITING", state=WaitingState(), initial=True)
        fsm.add_state(name="ANALYZING", state=AnalyzingState())
        fsm.add_state(name="ASSIGNING", state=AssigningState())
        fsm.add_state(name="MONITORING", state=MonitoringState())

        fsm.add_transition("WAITING", "ANALYZING")
        fsm.add_transition("WAITING", "WAITING")
        fsm.add_transition("ANALYZING", "ASSIGNING")
        fsm.add_transition("ASSIGNING", "MONITORING")
        fsm.add_transition("MONITORING", "WAITING")
        fsm.add_transition("MONITORING", "MONITORING")

        self.add_behaviour(fsm)



class IdleState(State):
    async def run(self):
        print("RescueAgent: IDLE - waiting for task...")
        msg = await self.receive(timeout=10)

        if msg and msg.get_metadata("performative") == "request":
            print(f"RescueAgent: Received task -> {msg.body}")
            self.set_next_state("RESPONDING")
        else:
            self.set_next_state("IDLE")


class RespondingState(State):
    async def run(self):
        print("RescueAgent: RESPONDING - moving to flood zone...")
        await asyncio.sleep(3)
        self.set_next_state("RESCUING")


class RescuingState(State):
    async def run(self):
        print("RescueAgent: RESCUING victims...")
        await asyncio.sleep(3)
        self.set_next_state("REPORTING")


class ReportingState(State):
    async def run(self):
        print("RescueAgent: REPORTING rescue completion.")

        msg = Message(to="joshua_dcit403@xmpp.jp")
        msg.set_metadata("performative", "inform")
        msg.body = "RescueCompleted:ZoneA"
        await self.send(msg)

        self.set_next_state("IDLE")


class RescueAgent(Agent):
    async def setup(self):
        print("RescueAgent started.")

        fsm = FSMBehaviour()

        fsm.add_state(name="IDLE", state=IdleState(), initial=True)
        fsm.add_state(name="RESPONDING", state=RespondingState())
        fsm.add_state(name="RESCUING", state=RescuingState())
        fsm.add_state(name="REPORTING", state=ReportingState())

        fsm.add_transition("IDLE", "RESPONDING")
        fsm.add_transition("IDLE", "IDLE")
        fsm.add_transition("RESPONDING", "RESCUING")
        fsm.add_transition("RESCUING", "REPORTING")
        fsm.add_transition("REPORTING", "IDLE")

        self.add_behaviour(fsm)


async def main():
    sensor = FloodSensorAgent("joshua_dcit403@xmpp.jp", "dcit403")
    coordinator = CoordinatorAgent("joshua_dcit403@xmpp.jp", "dcit403")
    rescue = RescueAgent("joshua_dcit403@xmpp.jp", "dcit403")

    await sensor.start()
    await coordinator.start()
    await rescue.start()

    await asyncio.sleep(60)

    await sensor.stop()
    await coordinator.stop()
    await rescue.stop()


if __name__ == "__main__":
    asyncio.run(main())