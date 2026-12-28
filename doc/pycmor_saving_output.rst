====================
Usage: Saving Output
====================

This section of the documentation shows what control you have over output file generation.

Output Location
---------------

Use the key ``output_directory`` to determine where output will be stored:

.. code-block:: yaml

    rules:
      - ... other rule configuration ..
        output_directory: /some/path/on/the/system
        ... other rule configuration ...
      - ... other rule configuration ..
        output_directory: .  # Relative to the current working path
        ... other rule configuration ...
      - ...another rule...

Frequency Grouping
------------------

In the rule section for a particular output, you can control how many timesteps (expressed in days, months, years, etc)
should be contained in each file. You can use the key ``"file_timespan"``:

.. code-block::  yaml

    rules:
      - ... other rule configuration ...
        file_timespan: 50YE
        ... other rule configuration ...
      - ...another rule...

The full list of possibilities for the frequency strings can be found here: https://pandas.pydata.org/docs/user_guide/timeseries.html#offset-aliases

This can also be changed globally and overridden on a per-rule basis. You can either do this in the inherit section, or, in the ``pycmor`` configuration as
the key ``file_timespan``. Note that the ``pycmor`` configuration can also be shared across runs, see the detailed information in :ref:`pycmor_configuration`

Data Type of Latitude and Longitude
-----------------------------------

Latitude, longitude and their bounds are written as ``float64``. This is the type of both axes in the CMIP7 coordinate
table (``"type": "double"``), and CMOR takes it from there as well. Only the file is affected, not the data in memory.

Use ``latlon_dtype: keep`` to write them in the type they have:

.. code-block::  yaml

    rules:
      - ... other rule configuration ...
        latlon_dtype: keep
        ... other rule configuration ...
      - ...another rule...

For all rules, put the key into the ``inherit`` section, or set the environment variable ``PYCMOR_LATLON_DTYPE=keep``.

The option applies to ``lat``, ``lon``, ``latitude``, ``longitude`` and their bounds (``lat_bnds``, ``lat_bounds``, ...).
If yours have other names, list them all, bounds included:

.. code-block::  yaml

    rules:
      - ... other rule configuration ...
        latlon_names: [nav_lat, nav_lon, nav_lat_bnds, nav_lon_bnds]
        ... other rule configuration ...
