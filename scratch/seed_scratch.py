# throwaway: quick seed for local testing, will fold into simulator.py
import random

random.seed(0)
print([random.randint(1, 9999) for _ in range(5)])
