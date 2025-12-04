variables = {
    'x': ('normal', {'loc': 0.0, 'scale': 1.0}),
    'y': ('uniform', {'low': 0.0, 'high': 10.0}),
}


def model(s):
    x = s['x']
    y = s['y']
    return {'value': x * y + x**2, 'x': x, 'y': y}
