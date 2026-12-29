import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

RULES = Path(__file__).resolve().parents[1]/'rules'
spec = importlib.util.spec_from_file_location('land_requested_module',RULES/'requested_land.py')
land = importlib.util.module_from_spec(spec)
spec.loader.exec_module(land)


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self,key,default)


class TestRequestedLand(unittest.TestCase):
    def test_model_lakes_at_land_and_water_points(self):
        cov,domain=land.lake_geometry(np.array([.49,.49,.50,.51,1.]),np.array([.2,.6,.5,.2,.0]))
        np.testing.assert_equal(cov,[0,1,0,.2,0])
        np.testing.assert_equal(domain,[False,True,False,True,True])

    def test_lake_fraction_preserves_exact_endpoints_in_written_file(self):
        from pycmor.std_lib.files import _encoding_from_dask_chunks
        options = next(r for r in land.rules() if r['model_variable']=='sftlaf')
        rule = Rule(**options, _pycmor_cfg=lambda key: 1)
        percentages = np.array([0,100,100,0,.125], dtype='float32')
        ds = xr.Dataset({'sftlaf': ('cell', percentages)})
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'sftlaf.nc'
            ds.to_netcdf(path, encoding=_encoding_from_dask_chunks(ds, rule), engine='netcdf4')
            with netCDF4.Dataset(path) as written:
                np.testing.assert_array_equal(written['sftlaf'][:], percentages)

    def test_native_flux_identity_and_missing_land(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)
            grid=p/'grid.nc'
            xr.Dataset({'lat':('ncells',[-75.,30.,45.,0.]),'lon':('ncells',[10.,20.,30.,40.])}).to_netcdf(grid)
            cells=p/'gridlist.txt'
            cells.write_text('10 -75 1 1\n20 30 2 2\n30 45 0 3\n')
            files=[]
            for name,value in [('evspsbl',.003),('tran',.001),('ec',.0005)]:
                path=p/f'{name}.out'
                pd.DataFrame(dict(Lon=20.,Lat=30.,Year=2000,Day=np.arange(1,367),Total=value)).to_csv(path,sep=' ',index=False)
                files.append(str(path))
            base=dict(land_gridlist_file=str(cells),grid_file=str(grid),lr_land_year=2000)
            item=next(r for r in land.rules() if r['model_variable']=='evspsblsoi')
            ds=land.load(None,Rule(**base,**item,lr_source_files=files))
            np.testing.assert_allclose(ds.evspsblsoi[0],[np.nan,.0015,np.nan,0],equal_nan=True)
            self.assertEqual(ds.time.size,366)
            self.assertEqual((ds.time_bnds[59,0].item().month,ds.time_bnds[59,0].item().day),(2,29))
            item=next(r for r in land.rules() if r['model_variable']=='evspsblveg')
            ds=land.load(None,Rule(**base,**item,lr_source_files=[files[-1]]))
            np.testing.assert_allclose(ds.evspsblveg[-1],[0,.0005,0,0])
            bad=pd.read_csv(files[0],sep=' ').iloc[:-1]
            bad.to_csv(files[0],sep=' ',index=False)
            with self.assertRaisesRegex(ValueError,'Missing native LPJG cells/time'):
                land.load(None,Rule(**base,**item,lr_source_files=[files[0]]))

    def test_moss_cover_is_retained_and_unclosed_total_detected(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp)
            keys=dict(Lon=[0.,0.],Lat=[50.,50.],Year=[2000,2001])
            def table(name,**kwargs):
                path=p/name
                pd.DataFrame(dict(**keys,**kwargs)).to_csv(path,sep=' ',index=False)
                return str(path)
            total=table('vegFrac',Total=[70.,85.])
            groups=tuple(table(g,Total=[v,v]) for g,v in zip(land.GROUP_COVER,[20.,5.,25.,5.,5.]))
            moss=table('fpc',pmoss=[.2,.2],PEAT_STANDFRAC=[.5,.5])
            d=land._annual_closure(total,groups,moss)
            self.assertAlmostEqual(d[2000],0)
            self.assertAlmostEqual(d[2001],15)

    def test_incomplete_hourly_source_rejected(self):
        with TemporaryDirectory() as tmp:
            path=Path(tmp)/'sample.nc'
            with netCDF4.Dataset(path,'w') as ds:
                for dim,n in [('time_counter',2),('cell',1),('bnds',2)]:
                    ds.createDimension(dim,n)
                t=ds.createVariable('time_counter','f8','time_counter')
                t.units='hours since 2001-01-01'
                t[:]=[.5,1.5];t.bounds='time_bnds'
                ds.createVariable('time_bnds','f8',('time_counter','bnds'))[:]=[[0.,1.],[1.,2.]]
                for key in ('lat','lon'):
                    ds.createVariable(key,'f8','cell')[:]=[0.]
                v=ds.createVariable('rsds','f4',('time_counter','cell'));v.units='W m-2';v.online_operation='average'
            with netCDF4.Dataset(path) as ds,self.assertRaisesRegex(ValueError,'Incomplete or uncentred'):
                land._check_oifs_stream(ds,'rsds',2001,np.array([0.]),np.array([0.]))

    def test_staged_source_missing_and_ice_condition(self):
        with TemporaryDirectory() as tmp:
            p=Path(tmp);grid=p/'grid.nc';grid.write_text('grid')
            raw=Rule(EXP=p,PERIOD='20000101-20041231',YEARS=[2000],leg_for=lambda year:'20000101-20041231')
            rule=next(r for r in land.rules() if r['model_variable']=='lithk')
            log=p/'log/oifs'/f'NODE.001_01_{raw.PERIOD}'; log.parent.mkdir(parents=True);log.write_text(' ECE_LANDICE = F,\n')
            with self.assertRaisesRegex(ValueError,'UNREVIEWED_ICE_SHEET'):
                land.materialize(rule,raw,{},grid,{})
            _, frozen=land.materialize(rule,raw,{},grid,{'land_ice_representation':'orography_and_mask'})
            self.assertEqual(frozen['lr_group'],'requested_land')
            self.assertIn(str(log),frozen['lr_auxiliary_files'])
            rule=next(r for r in land.rules() if r['model_variable']=='evspsblveg')
            with self.assertRaisesRegex(ValueError,'MISSING_INPUT'):
                land.materialize(rule,raw,{},grid,{})


if __name__=='__main__':
    unittest.main()


class TestReviewMasks(unittest.TestCase):
    """F64/F65: only cells become missing; every remaining value is unchanged."""

    def setUp(self):
        self.values = xr.DataArray(np.arange(12, dtype='float32').reshape(3, 4), dims=('time', 'cell'), name='mrro',
                                   attrs={'units': 'kg m-2 s-1'})

    def test_native_land_keeps_land_values_and_sets_sea_missing(self):
        land_cells = np.array([True, False, True, False])
        original = land._geography
        land._geography = lambda *args: (land_cells, None, None)
        try:
            out = land.mask_to_model_land(self.values, Rule())
        finally:
            land._geography = original
        np.testing.assert_array_equal(out.values[:, land_cells], self.values.values[:, land_cells])
        self.assertTrue(np.isnan(out.values[:, ~land_cells]).all())
        self.assertEqual((out.dtype, out.attrs), (self.values.dtype, self.values.attrs))

    def test_regular_grid_uses_remapped_lsm_and_leaves_time_bounds(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'atm_remapped_1m_lsm_2000-2000.nc'
            lsm = np.array([[0., .6], [.5, 1.]])
            xr.Dataset({'lsm': (('time_counter', 'lat', 'lon'), np.stack([lsm, lsm]))}).to_netcdf(path)
            data = xr.Dataset({'snd': (('time', 'lat', 'lon'), np.ones((2, 2, 2))),
                               'time_bnds': (('time', 'bnds'), np.zeros((2, 2)))})
            out = land.mask_to_model_land(data, Rule(land_mask_file=str(path)))
        np.testing.assert_array_equal(np.isnan(out.snd.values[0]), [[True, False], [True, False]])
        self.assertEqual(out.time_bnds.dims, ('time', 'bnds'))

    def test_snow_mask_drops_snow_free_days_only(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'atmos_day_snw_2000-2000.nc'
            with netCDF4.Dataset(path, 'w') as ds:
                ds.createDimension('time_counter', 3); ds.createDimension('axis_nbounds', 2)
                ds.createDimension('cell', 4)
                t = ds.createVariable('time_counter', 'f8', ('time_counter',))
                t.units = 'days since 2000-01-01'; t.calendar = 'standard'; t.bounds = 'time_counter_bounds'
                t[:] = [.5, 1.5, 2.5]
                # As XIOS writes them: the bounds have no units attribute.
                ds.createVariable('time_counter_bounds', 'f8', ('time_counter', 'axis_nbounds'))[:] = [[0, 1], [1, 2], [2, 3]]
                ds.createVariable('snw', 'f4', ('time_counter', 'cell'))[:] = [[0, 1, 0, 2], [3, 0, 0, 2], [1, 1, 1, 1]]
            days = pd.date_range('2000-01-01T12:00', periods=3, freq='D')
            data = self.values.assign_coords(time=days)
            out = land.mask_where_no_snow(data, Rule(snow_mask_file=str(path)))
            np.testing.assert_array_equal(np.isnan(out.values), [[1, 0, 1, 0], [0, 1, 1, 0], [0, 0, 0, 0]])
            np.testing.assert_array_equal(out.values[~np.isnan(out.values)], data.values[~np.isnan(out.values)])
            with self.assertRaisesRegex(ValueError, 'outside snow-mask day'):
                land.mask_where_no_snow(data.assign_coords(time=days + pd.Timedelta('1D')),
                                        Rule(snow_mask_file=str(path)))
            # The residue below the threshold counts as no snow.
            out = land.mask_where_no_snow(data, Rule(snow_mask_file=str(path), snow_mask_threshold=1.5))
            np.testing.assert_array_equal(np.isnan(out.values), [[1, 1, 1, 0], [0, 1, 1, 0], [1, 1, 1, 1]])

    @staticmethod
    def _weights(path, src_lat, src_lon, links, ncell=4):
        """SCRIP weights; the source points listed in the coupler's own order."""
        with netCDF4.Dataset(path, 'w') as ds:
            ds.createDimension('src_grid_size', len(src_lat)); ds.createDimension('dst_grid_size', ncell)
            ds.createDimension('num_links', len(links)); ds.createDimension('num_wgts', 1)
            for name, values in (('src_grid_center_lat', src_lat), ('src_grid_center_lon', src_lon)):
                v = ds.createVariable(name, 'f8', ('src_grid_size',)); v.units = 'radians'; v[:] = np.deg2rad(values)
            ds.createVariable('src_address', 'i4', ('num_links',))[:] = [a + 1 for a, _, _ in links]
            ds.createVariable('dst_address', 'i4', ('num_links',))[:] = [b + 1 for _, b, _ in links]
            ds.createVariable('remap_matrix', 'f8', ('num_links', 'num_wgts'))[:] = [[w] for _, _, w in links]

    def test_land_or_fesom_sea_ice_keeps_land_and_ice_cells(self):
        land_cells = np.array([True, False, False, False])
        with TemporaryDirectory() as tmp:
            # FESOM nodes at lat 0, 10, 20; the coupler lists them as 20, 0, 10.
            self._weights(Path(tmp)/'w.nc', [20., 0., 10.], [0., 0., 0.],
                          [(1, 1, 1.), (2, 2, 1.), (0, 3, .5), (2, 3, .5)])
            with netCDF4.Dataset(Path(tmp)/'a_ice.nc', 'w') as ds:
                ds.createDimension('time', 2); ds.createDimension('nod2', 3)
                t = ds.createVariable('time', 'f8', ('time',)); t.units = 'seconds since 2000-01-01'
                t[:] = [43200, 129600]
                ds.createVariable('lat', 'f4', ('nod2',))[:] = [0, 10, 20]
                ds.createVariable('lon', 'f4', ('nod2',))[:] = [0, 0, 0]
                ds.createVariable('a_ice', 'f4', ('time', 'nod2'))[:] = [[0, .3, 0], [0, 0, .2]]
            rule = Rule(sea_ice_source='fesom', sea_ice_file=str(Path(tmp)/'a_ice.nc'),
                        sea_ice_weights=str(Path(tmp)/'w.nc'))
            # 3-hourly points: Jan 1 03:00, Jan 2 00:00 (closes Jan 1), Jan 2 03:00.
            times = pd.to_datetime(['2000-01-01T03:00', '2000-01-02T00:00', '2000-01-02T03:00'])
            data = self.values.assign_coords(time=times)
            original = land._geography
            land._geography = lambda *args: (land_cells, None, None)
            try:
                out = land.mask_to_land_or_sea_ice(data, rule)
            finally:
                land._geography = original
        # Cell 1 gets node 0 (no ice), cell 2 node 10, cell 3 half of nodes 20 and 10.
        np.testing.assert_array_equal(np.isnan(out.values), [[0, 1, 0, 0], [0, 1, 0, 0], [0, 1, 1, 0]])
        np.testing.assert_array_equal(out.values[~np.isnan(out.values)], data.values[~np.isnan(out.values)])

    def test_amip_sea_ice_uses_the_records_around_the_day_and_reads_a_climatology_at_its_own_year(self):
        land_cells = np.array([False, False, False, False])
        with TemporaryDirectory() as tmp:
            self._weights(Path(tmp)/'w.nc', [0., 0., 10., 10.], [0., 10., 0., 10.],
                          [(0, 0, 1.), (1, 1, 1.), (2, 2, 1.), (3, 3, 1.)])
            with netCDF4.Dataset(Path(tmp)/'siconc.nc', 'w') as ds:
                ds.createDimension('time', 3); ds.createDimension('lat', 2); ds.createDimension('lon', 2)
                t = ds.createVariable('time', 'f8', ('time',)); t.units = 'days since 1871-01-01'
                t[:] = [14.5, 45, 73.5]
                ds.createVariable('lat', 'f8', ('lat',))[:] = [0, 10]
                ds.createVariable('lon', 'f8', ('lon',))[:] = [0, 10]
                ds.createVariable('siconc', 'f4', ('time', 'lat', 'lon'))[:] = [
                    [[50, 0], [0, 0]], [[0, 20, ], [0, 0]], [[0, 0], [5, 0]]]
            rule = Rule(sea_ice_source='amip', sea_ice_file=str(Path(tmp)/'siconc.nc'),
                        sea_ice_weights=str(Path(tmp)/'w.nc'))
            # Jan 20 lies between the January and February records, Mar 1 between February and March.
            times = pd.to_datetime(['1990-01-20T12:00', '1990-03-01T12:00', '1990-03-30T12:00'])
            original = land._geography
            land._geography = lambda *args: (land_cells, None, None)
            try:
                out = land.mask_to_land_or_sea_ice(self.values.assign_coords(time=times), rule)
            finally:
                land._geography = original
        np.testing.assert_array_equal(np.isnan(out.values), [[0, 0, 1, 1], [1, 0, 0, 1], [1, 1, 0, 1]])

    def test_sea_ice_points_that_miss_the_coupler_grid_are_refused(self):
        with TemporaryDirectory() as tmp:
            self._weights(Path(tmp)/'w.nc', [0., 10.], [0., 0.], [(0, 0, 1.)])
            with self.assertRaisesRegex(ValueError, 'do not match'):
                land._remap_matrix(str(Path(tmp)/'w.nc'), np.array([0., 11.]), np.array([0., 0.]))
