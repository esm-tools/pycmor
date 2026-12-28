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

Data Type of Coordinates
------------------------

Coordinates and their bounds are written in the type that the CMIP7 coordinate table gives for the axis, for example
``float64`` for latitude, longitude and pressure levels (``"type": "double"``). Only the file is affected, not the data in
memory. Time and text coordinates are not touched.

The key ``coordinate_dtype`` changes this:

``table``
    The type in the coordinate table. This is the default.
``keep``
    The type the coordinates already have.
``float32`` or ``float64``
    This type for all of them.

.. code-block::  yaml

    rules:
      - ... other rule configuration ...
        coordinate_dtype: keep
        ... other rule configuration ...
      - ...another rule...

For all rules, put the key into the ``inherit`` section, or set the environment variable ``PYCMOR_COORDINATE_DTYPE=keep``.

Coordinates are found by their name in the table (``lat`` or ``latitude``), and bounds by the ``bounds`` attribute of the
coordinate or the endings ``_bnds`` and ``_bounds``. If your model uses other names, add them; they are written as
``float64``:

.. code-block::  yaml

    rules:
      - ... other rule configuration ...
        coordinate_names: [nav_lat, nav_lon]
        ... other rule configuration ...
