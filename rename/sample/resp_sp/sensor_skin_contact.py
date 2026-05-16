#TODO clean up the functions
#TODO call common functions from utils (e.g. SignalProcessing)

import pandas as pd
import numpy as np
import math
import scipy
from scipy.signal import find_peaks
from scipy.stats import skew as _scipy_skew, kurtosis as _scipy_kurtosis

# import utilities as util
# from utilities import signal_processing

from resp_sp.utils import sliding_window_multi, generate_sawtooth_template
from resp_sp.algorithm import compute_correlation
from resp_sp.signal_processing import PreProcessing
from resp_sp.spo2_sqa import assess_ppg_quality


def define_params_tdomain():
    params = {
        'sampling_time': 0.06,
        'window_mva': 15,
        'window_mva_activeness': 25,
        'window_bl': 250,
        'window_art_mva': 83,
        'window_art_bl': 667,
        'window_smooth_output': 9,
        'th_prepro': 3,
        'lag': 10,
        'coef_A': 1.4,
        'coef_B': 0.7,
        'val_min': 1.0,
        'val_max': 30,
        'window_size': 1083,
        'window_shift': 16*1,
        'threshold_x_01': 300,
        'threshold_y_01': 310,
        'threshold_z_01': 1060,
        'threshold_x_12': 1700,
        'threshold_y_12': 2400,
        'threshold_z_12': 1600
    }
    return params

class SignalProcessing():
    """
    Class signal_processing performs preprocessing including filtering and artifact removal

    input: Xin
        Xin[:,0] = timestamp
        Xin[:,1] = sensor value

    input: params
        params = {
        'window_mva': ...,
        'window_bl': ...,
        'window_art_mva': ...,
        'window_art_bl': ...,
        'window_smooth_output': ...,
        'th_prepro': ...
        }            
    """

    def __init__(self, Xin=None, params=None):
        if Xin is not None:
            self.time = Xin[:, 0].reshape(-1)
            self.val = Xin[:, 1].reshape(-1)

        if params is not None:
            self.window_mva = params["window_mva"]
            self.window_mva_activeness = params['window_mva_activeness']
            self.window_bl = params["window_bl"]
            self.window_art_mva = params["window_art_mva"]
            self.window_art_bl = params["window_art_bl"]
            self.window_smooth_output = params["window_smooth_output"]
            self.th = params["th_prepro"]

        self.mva_time = []  # moving average
        self.mva_val = []

        self.bl_val = []  # baseline
        self.bl_time = []

        self.blrm_val = []  # baseline removal
        self.blrm_time = []

        self.art_val = []  # artifact
        self.art_time = []

        self.artbl_val = []  # artifact baseline
        self.artbl_time = []

        self.output = []  # output

    def moving_average(self, time, val, window_size):
        """
        If window_size==0: returns input
        """
        if window_size == 0:
            mva_time = time
            mva_val = val
        else:
            temp = pd.Series(val)
            temp_mva = temp.rolling(window=window_size, center=True).mean()
            mva_val = temp_mva[int(math.floor(window_size/2)):(len(temp)-int(math.floor(window_size/2)))]
            mva_val = np.array(mva_val)

            mva_time = time[int(math.floor(window_size/2)):(len(time)-int(math.floor(window_size/2)))]
        return mva_time, mva_val

    def baseline(self, time, val, window_size):
        """
        If window_size==0: returns input
        """
        if window_size == 0:
            bl_time = time
            bl_val = val
        else:
            temp = pd.Series(val)
            temp_bl = temp.rolling(window=window_size, center=True).median()  # median filter
            bl_val = temp_bl[int(math.floor(window_size/2)):(len(temp)-int(math.floor(window_size/2)))]
            bl_val = np.array(bl_val)

            bl_time = time[int(math.floor(window_size/2)):(len(time)-int(math.floor(window_size/2)))]
        return bl_time, bl_val

    # Baseline removal followed by zero padding front and back
    """
    def baseline_removal(self, signal_time, signal_val, baseline_time, baseline_val):
        signal_time = list(signal_time)
        baseline_time = list(baseline_time)
        blrm_val = signal_val[signal_time.index(baseline_time[0]):signal_time.index(baseline_time[-1])+1] - baseline_val
        output1 = np.pad(blrm_val, (555, 555), 'constant', constant_values=0)  # 0 padding for KT, padding
                                                                               # 720 for data length of 40s to get
                                                                               # exactly 1 result and no need to take median
                                                                               # 555 for data length of 60s
        blrm_val = output1
        time_end = max(baseline_time)
        time_ramp = baseline_time[-1] - baseline_time[-2]
        for i in range(2000):
            append_val = time_end + (i + 1) * time_ramp
            baseline_time = np.append(baseline_time, append_val)   # 0 padding for RR calculation
        return baseline_time, blrm_val

    """
    # Normal baseline removal

    def baseline_removal(self, signal_time, signal_val, baseline_time, baseline_val):
        signal_time = list(signal_time)
        baseline_time = list(baseline_time)
        blrm_val = signal_val[signal_time.index(baseline_time[0]):signal_time.index(
            baseline_time[-1]) + 1] - baseline_val
        return baseline_time, blrm_val

    def artifact(self, time, val, window_size, mva_filt=True):
        output = val[1:len(val)-1]**2 - val[0:len(val)-2] * val[2:len(val)]
        time = time[1:len(val)-1]

        output = np.abs(output)
        if mva_filt == True:  # smoothen the output (optional)
            time, output = self.moving_average(time, output, window_size)
        return time, output

    def artifact_removal(self, signal_time, signal_val, art_time, art_val, artbl_time, artbl_val, th, window_size, mva_filt=True):
        signal_time = list(signal_time)
        art_time = list(art_time)
        signal_val = signal_val[signal_time.index(artbl_time[0]):signal_time.index(artbl_time[-1])+1]
        art_val = art_val[art_time.index(artbl_time[0]):art_time.index(artbl_time[-1])+1]

        output = signal_val[art_val < th*artbl_val]
        if mva_filt == True:  # smoothen the output (optional)
            time = np.arange(0, len(output))
            _, output = self.moving_average(time, output, window_size)
        return output

    def run_signal_processing(self):
        """
        perform signal processing
        """
        self.mva_time,  self.mva_val = self.moving_average(self.time, self.val, self.window_mva)
        self.bl_time,   self.bl_val = self.baseline(self.mva_time, self.mva_val, self.window_bl)
        self.blrm_time, self.blrm_val = self.baseline_removal(self.mva_time, self.mva_val, self.bl_time, self.bl_val)
        self.art_time,   self.art_val = self.artifact(self.blrm_time, self.blrm_val, self.window_art_mva)
        self.artbl_time, self.artbl_val = self.baseline(self.art_time, self.art_val, self.window_art_bl)

    def run_signal_processing_for_activity(self):
        self.mva_time,  self.mva_val = self.moving_average(self.time, self.val, self.window_mva_activeness)
        self.art_time,   self.art_val = self.artifact(self.mva_time, self.mva_val, self.window_art_mva)



class signal_processing():
    def __init__(self, Xin=None, params=None):
        if Xin is not None:
            self.time = Xin[:, 0].reshape(-1)
            self.val = Xin[:, 1].reshape(-1)

        if params is not None:
            self.window_mva = params["window_mva"]
            self.window_bl = params["window_bl"]
            self.window_art_mva = params["window_art_mva"]
            self.window_art_bl = params["window_art_bl"]
            self.window_smooth_output = params["window_smooth_output"]
            self.th = params["th_prepro"]

        self.mva_time = []  # moving average
        self.mva_val = []

        self.bl_val = []  # baseline
        self.bl_time = []

        self.blrm_val = []  # baseline removal
        self.blrm_time = []

        self.art_val = []  # artifact
        self.art_time = []

        self.artbl_val = []  # artifact baseline
        self.artbl_time = []

        self.output = []  # output

    def moving_average(self, time, val, window_size):
        """
        If window_size==0: returns input
        """
        if window_size == 0:
            mva_time = time
            mva_val = val
        else:
            temp = pd.Series(val)
            temp_mva = temp.rolling(window=window_size, center=True).mean()
            mva_val = temp_mva[int(math.floor(window_size/2)):(len(temp)-int(math.floor(window_size/2)))]
            mva_val = np.array(mva_val)

            mva_time = time[int(math.floor(window_size/2)):(len(time)-int(math.floor(window_size/2)))]
        return mva_time, mva_val

    def baseline(self, time, val, window_size):
        """
        If window_size==0: returns input
        """
        if window_size == 0:
            bl_time = time
            bl_val = val
        else:
            temp = pd.Series(val)
            temp_bl = temp.rolling(window=window_size, center=True).median()  # median filter
            bl_val = temp_bl[int(math.floor(window_size/2)):(len(temp)-int(math.floor(window_size/2)))]
            bl_val = np.array(bl_val)

            bl_time = time[int(math.floor(window_size/2)):(len(time)-int(math.floor(window_size/2)))]
        return bl_time, bl_val

    def baseline_removal(self, signal_time, signal_val, baseline_time, baseline_val):
        signal_time = list(signal_time)
        baseline_time = list(baseline_time)
        blrm_val = signal_val[signal_time.index(baseline_time[0]):signal_time.index(baseline_time[-1])+1] - baseline_val
        return baseline_time, blrm_val

    # Baseline removal followed by zero padding front and back
    def baseline_removal_w_zero_padding(self, signal_time, signal_val, baseline_time, baseline_val):
        signal_time = list(signal_time)
        baseline_time = list(baseline_time)
        blrm_val = signal_val[signal_time.index(baseline_time[0]):signal_time.index(baseline_time[-1])+1] - baseline_val
        output1 = np.pad(blrm_val, (555, 555), 'constant', constant_values=0)  # 0 padding for KT, padding
        # 720 for data length of 40s to get
        # exactly 1 result and no need to take median
        # 555 for data length of 60s
        blrm_val = output1
        time_end = max(baseline_time)
        time_ramp = baseline_time[-1] - baseline_time[-2]
        for i in range(2000):
            append_val = time_end + (i + 1) * time_ramp
            baseline_time = np.append(baseline_time, append_val)   # 0 padding for RR calculation
        return baseline_time, blrm_val

    def artifact(self, time, val, window_size, mva_filt=True):
        output = val[1:len(val)-1]**2 - val[0:len(val)-2] * val[2:len(val)]
        time = time[1:len(val)-1]

        output = np.abs(output)
        if mva_filt == True:  # smoothen the output (optional)
            time, output = self.moving_average(time, output, window_size)
        return time, output

    def artifact_removal(self, signal_time, signal_val, art_time, art_val, artbl_time, artbl_val, th, window_size, mva_filt=True):
        signal_time = list(signal_time)
        art_time = list(art_time)

        signal_val = signal_val[signal_time.index(artbl_time[0]):signal_time.index(artbl_time[-1])+1]
        art_val = art_val[art_time.index(artbl_time[0]):art_time.index(artbl_time[-1])+1]

        output = signal_val[art_val < th*artbl_val]
        if mva_filt == True:  # smoothen the output (optional)
            time = np.arange(0, len(output))
            _, output = self.moving_average(time, output, window_size)
        return output

    def run_signal_processing(self):
        """
        perform signal processing
        """
        self.mva_time,  self.mva_val = self.moving_average(self.time, self.val, self.window_mva)
        self.bl_time,   self.bl_val = self.baseline(self.mva_time, self.mva_val, self.window_bl)
        self.blrm_time, self.blrm_val = self.baseline_removal(self.mva_time, self.mva_val, self.bl_time, self.bl_val)
        self.art_time,   self.art_val = self.artifact(self.blrm_time, self.blrm_val, self.window_art_mva)
        self.artbl_time, self.artbl_val = self.baseline(self.art_time, self.art_val, self.window_art_bl)

    def run_signal_processing_2(self):
        """
        perform signal processing
        """
        self.mva_time,  self.mva_val = self.moving_average(self.time, self.val, self.window_mva)
        self.bl_time,   self.bl_val = self.baseline(self.mva_time, self.mva_val, self.window_bl)
        self.blrm_time, self.blrm_val = self.baseline_removal_w_zero_padding(
            self.mva_time, self.mva_val, self.bl_time, self.bl_val)
        self.art_time,   self.art_val = self.artifact(self.blrm_time, self.blrm_val, self.window_art_mva)
        self.artbl_time, self.artbl_val = self.baseline(self.art_time, self.art_val, self.window_art_bl)

    def run_signal_processing_activity(self):
        """
        perform signal processing
        """
        self.mva_time,  self.mva_val = self.moving_average(self.time, self.val, self.window_mva)
        # print('Window size of the mva for activeness calculation: ', self.window_mva)
        # print(len(self.mva_time), len(self.mva_val))
        self.art_time,   self.art_val = self.artifact(
            self.mva_time, self.mva_val, self.window_art_mva)  # baseline not removed in this algorithm

    def remove_baseline(self):
        self.mva_time,  self.mva_val = self.moving_average(self.time, self.val, self.window_mva)
        self.bl_time,   self.bl_val = self.baseline(self.mva_time, self.mva_val, self.window_bl)
        self.blrm_time, self.blrm_val = self.baseline_removal(self.mva_time, self.mva_val, self.bl_time, self.bl_val)

    def motion_removal2(self, signal, nonactive_time):
        signal_time = list(signal[:, 0])
        signal_val = list(signal[:, 1])
        signal = pd.DataFrame(signal, columns=['timestamp', 'signal'])
        signal['timestamp'].astype(int)
        signal = signal.set_index('timestamp')
        # print(len(signal['signal']))
        nonactive_time = list(nonactive_time)
        nonactive_time = [int(x) for x in nonactive_time]
        nonactive_time_filter1 = list(filter(lambda time: time >= signal_time[0], nonactive_time))
        nonactive_time_filter2 = list(filter(lambda time: time <= signal_time[-1], nonactive_time_filter1))
        # print('Starting and ending point of nonactive time', nonactive_time[0], nonactive_time[-1])
        # print('Starting and ending point of signal index: ', signal.index[0], signal.index[-1])
        # nonactive_signal = signal.iloc[nonactive_time]
        # print('The length of nonactive time and signal', len(nonactive_time_filter2), len(signal))
        nonactive_signal = signal.loc[nonactive_time_filter2]
        nonactive_signal = list(nonactive_signal['signal'])
        # print('The length of the nonactive signal is: ', len(nonactive_signal))
        return nonactive_time_filter2, nonactive_signal



class DetectSensorOnskin():
    def __init__(self, val, dashboard_mode):  # TODO allow to modify params
        if dashboard_mode == 'HR':  # finger sensor
            self.is_ppg = True
            params_onoffskin = {
                "threshold": 3.3,
                "window_size": 750,
                "window_shift": 750,
                "freq_lim": 5,
                "bandpass_lower_lim": 0,
                "bandpass_higher_lim": 5,
                "signal_stdev_threshold": [1, 20],
                "threshold_2lightsources_median": 20,
            }

            prepro_params = {  # TODO clean up params that is not needed
                'sampling_time': 0.04,  # second
                'window_mva': 21,
                'window_bl': 250,
                'window_art_mva': 187,
                'window_art_bl': 750,
                'window_smooth_output': 13,  # smoothen output after artifact removal
                'th_prepro': 2,  # coefficient for artifact removal
                'lag': 2,
                'coef_A': 1.2,
                'coef_B': 0.12,
                'val_min': 1.5,
                'val_max': 10,
                # 'window_size': 1500,
                # 'window_shift': 25,
            }

        elif dashboard_mode == 'RR':  # chest sensor
            self.is_ppg = False
            params_onoffskin = {
                "threshold": 3,
                "window_size": 500,
                "window_shift": 250,
                "freq_lim": 2,
                "bandpass_lower_lim": 0.18,
                "bandpass_higher_lim": 0.68,
                "signal_stdev_threshold": [1, 20],
            }

            prepro_params = {  # TODO clean up params that is not needed
                'sampling_time': 0.06,  # second
                'window_mva': 15,
                'window_bl': 250,
                'window_art_mva': 83,
                'window_art_bl': 666,
                'window_smooth_output': 9,  # smoothen output after artifact removal
                'th_prepro': 3,  # coefficient for artifact removal
                'lag': 2,
                'coef_A': 1.2,
                'coef_B': 0.08,
                'val_min': 1.5,
                'val_max': 15,
                # 'window_size': 1083,
                # 'window_shift': 17,
            }

        self.freq_lim = params_onoffskin['freq_lim']
        self.window_size = params_onoffskin['window_size']
        self.window_shift = params_onoffskin['window_shift']
        self.threshold_onoff_skin = params_onoffskin['threshold']
        self.bandpass_lower_lim = params_onoffskin['bandpass_lower_lim']
        self.bandpass_higher_lim = params_onoffskin['bandpass_higher_lim']
        self.signal_stdev_threshold = params_onoffskin["signal_stdev_threshold"]

        self.val = val
        self.prepro_params = prepro_params
        self.T = prepro_params['sampling_time']
        self.fs = 1/self.T

    def run_fft(self, Xin, fs, n_fft=2**12):  # TODO remove this and have it as utils
        Xin = Xin*np.hanning(len(Xin))
        yf = scipy.fftpack.fft(Xin, n=n_fft)
        N = int(len(yf)/2+1)
        signal_fft = np.abs(yf[0:N])
        signal_fft = signal_fft*signal_fft
        signal_fft = self.minmaxscale(signal_fft)
        x_freq = np.linspace(0, fs/2, N)
        return x_freq, signal_fft

    def minmaxscale(self, x):
        min_val = np.min(x)
        max_val = np.max(x)
        y = [(x[i]-min_val) / (max_val-min_val) for i in range(len(x))]
        return np.array(y)

    def modified_fft(self, Xin, fs, n_fft=2**12, phase=False):
        Xin = Xin*np.hanning(len(Xin))
        yf = scipy.fftpack.fft(Xin, n=n_fft)
        yf = scipy.fftpack.fftshift(yf)
        N = len(yf)

        signal_fft = np.abs(yf)
        signal_fft = signal_fft*signal_fft
        signal_fft = self.minmaxscale(signal_fft)
        x_freq = np.linspace(-fs/2, fs/2, N)
        if phase == False:
            return x_freq, signal_fft
        else:
            p = np.angle(yf)
            # p = p[0:N]
            # p = np.unwrap(p)
            return x_freq, signal_fft, p/np.pi

    def calculate_phase_diff(self, y, fs):
        y = y - np.mean(y)
        freq, mag, p = self.modified_fft(y, fs, phase=True)
        peaks_fft, _ = find_peaks(mag, height=0.001)

        if len(peaks_fft) == 0:
            peak_phase = []
        else:
            sorted_mag_peaks = sorted(mag[peaks_fft], reverse=True)
            phase_idx = np.where(mag == sorted_mag_peaks[0])
            peak_phase = p[phase_idx]

        if len(peak_phase) == 2:
            phase_diff = np.abs(peak_phase[0] - peak_phase[1])
        else:
            phase_diff = 0
        return phase_diff

    def calculate_peak_ratio(self, y, fs, freq_lim, is_ppg, threshold_onoff_skin, bandpass_lower_lim, bandpass_higher_lim):
        y = y - np.mean(y)
        freq, mag = self.run_fft(y, fs)
        freq = freq[np.where(freq <= freq_lim)]
        mag = mag[:len(freq)]

        idx_higher = np.where(freq <= bandpass_higher_lim)
        freq = freq[idx_higher]
        idx_h = [x for xs in idx_higher for x in xs]
        idx_lower = np.where(freq >= bandpass_lower_lim)
        freq = freq[idx_lower]
        idx_l = [x for xs in idx_lower for x in xs]
        mag = mag[idx_l[0]:idx_h[-1]+1]

        peaks_fft, _ = find_peaks(mag, height=0.001)
        sorted_mag_peaks = sorted(mag[peaks_fft], reverse=True)
        if len(sorted_mag_peaks) >= 2:
            peak_ratio = sorted_mag_peaks[0]/sorted_mag_peaks[1]
            peak_ratio = np.clip(peak_ratio, 0, 1000)
        elif len(sorted_mag_peaks) == 1:
            peak_ratio = math.inf
        else:
            peak_ratio = 1

        if is_ppg:
            if (peak_ratio <= threshold_onoff_skin) | (peak_ratio == math.inf):
                sensor_status = 0  # 'off-skin'
            else:
                sensor_status = 1  # 'on-skin'
        else:
            if (peak_ratio <= threshold_onoff_skin) | (peak_ratio == math.inf):
                sensor_status = 0  # 'off-skin'
            else:
                sensor_status = 1  # 'on-skin'

        return sensor_status, peak_ratio

    def determine_onskin(self, list_onskin):

        if len(list_onskin) > 1:
            if sum(list_onskin) >= math.ceil(len(list_onskin)/2):
                output = 1
            else:
                output = 0
        else:
            output = list_onskin[0]
        return int(output)

    def run_calculation(self):

        prepro_signal = signal_processing(self.val, self.prepro_params)  # input to signal processing
        prepro_signal.remove_baseline()

        y = prepro_signal.blrm_val

        self.list_output_peakratio = []
        self.list_onskin_status = []
        self.list_phase_diff = []

        for i in range(0, len(y), self.window_shift):

            temp_window = y[i:i+self.window_size]

            sensor_status, peak_ratio = self.calculate_peak_ratio(
                temp_window, self.fs, self.freq_lim, self.is_ppg, self.threshold_onoff_skin, self.bandpass_lower_lim, self.bandpass_higher_lim)

            temp_phase_diff = self.calculate_phase_diff(temp_window, self.fs)

            self.list_output_peakratio = np.append(self.list_output_peakratio, peak_ratio)
            self.list_onskin_status = np.append(self.list_onskin_status, sensor_status)
            self.list_phase_diff = np.append(self.list_phase_diff, temp_phase_diff)

        self.onskin_status = self.determine_onskin(self.list_onskin_status)
        return

    def run_calculation_2(self):
        prepro_signal = signal_processing(self.val, self.prepro_params)
        bl_time, bl_val = prepro_signal.baseline(prepro_signal.time, prepro_signal.val, prepro_signal.window_bl)
        baseline_time, blrm_val = prepro_signal.baseline_removal(prepro_signal.time, prepro_signal.val, bl_time, bl_val)

        y = blrm_val

        self.list_output_stdev = []
        self.list_onskin_status_stdev = []

        self.list_output_skewness = []
        self.list_output_kurtosis = []

        for i in range(0, len(y), self.window_shift):

            temp_window = y[i:i+self.window_size]

            if len(temp_window) < self.window_size:
                continue

            temp_stdev = np.std(temp_window)

            temp_skew = scipy.stats.skew(temp_window)
            temp_kurtosis = scipy.stats.kurtosis(temp_window)

            if (temp_stdev <= self.signal_stdev_threshold[0]) | (temp_stdev >= self.signal_stdev_threshold[1]):
                sensor_status = 0
            else:
                sensor_status = 1

            self.list_output_stdev = np.append(self.list_output_stdev, temp_stdev)
            self.list_output_skewness = np.append(self.list_output_skewness, temp_skew)
            self.list_output_kurtosis = np.append(self.list_output_kurtosis, temp_kurtosis)

            self.list_onskin_status_stdev = np.append(self.list_onskin_status_stdev, sensor_status)

        self.onskin_status_stdev = self.determine_onskin(self.list_onskin_status_stdev)

        return

def calculate_activeness(xaccl, yaccl, zaccl, params):
    Xinput, Yinput, Zinput = np.array([np.arange(len(xaccl)), xaccl]).T, np.array(
        [np.arange(len(yaccl)), yaccl]).T, np.array([np.arange(len(zaccl)), zaccl]).T
    threshold_x_01, threshold_y_01, threshold_z_01 = params['threshold_x_01'], params['threshold_y_01'], params['threshold_z_01']
    threshold_x_12, threshold_y_12, threshold_z_12 = params['threshold_x_12'], params['threshold_y_12'], params['threshold_z_12']
    cls_sp_x = SignalProcessing(Xinput, params)
    cls_sp_y = SignalProcessing(Yinput, params)
    cls_sp_z = SignalProcessing(Zinput, params)
    cls_sp_x.run_signal_processing_for_activity()
    cls_sp_y.run_signal_processing_for_activity()
    cls_sp_z.run_signal_processing_for_activity()
    activeness, t_activeness = np.zeros(len(cls_sp_x.art_val)), []
    for i in range(0, len(cls_sp_x.art_val)):
        window_sum_x = cls_sp_x.art_val[i]
        window_sum_y = cls_sp_y.art_val[i]
        window_sum_z = cls_sp_z.art_val[i]
        if ((window_sum_x > threshold_x_01 and window_sum_y > threshold_y_01) or (window_sum_x > threshold_x_01 and window_sum_z > threshold_z_01) or (window_sum_y > threshold_y_01 and window_sum_z > threshold_z_01)):
            activeness[i] = 1
        if ((window_sum_x > threshold_x_12 and window_sum_y > threshold_y_12) or (window_sum_x > threshold_x_12 and window_sum_z > threshold_z_12) or (window_sum_y > threshold_y_12 and window_sum_z > threshold_z_12)):
            activeness[i] = 2
        t_activeness = np.append(t_activeness, cls_sp_x.art_time[i])
    return t_activeness, activeness

def moving_average(time, val, window_size):
    """
    If window_size==0: returns input
    """
    if window_size == 0:
        mva_time = time
        mva_val = val
    else:
        temp = pd.Series(val)
        temp_mva = temp.rolling(window=window_size, center=True).mean()
        mva_val = temp_mva[int(math.floor(window_size/2)):(len(temp)-int(math.floor(window_size/2)))]
        mva_val = np.array(mva_val)

        mva_time = time[int(math.floor(window_size/2)):(len(time)-int(math.floor(window_size/2)))]
    return mva_time, mva_val


def calc_accl_std(data):
    """ define parameters """
    SLIDING_WINDOW_SIZE = 16
    WINDOW_SIZE = 1000
    ON_OFF_SKIN_ACCL_THRESHOLD = 0.35
    ON_OFF_SKIN_OPTICAL_THRESHOLD = 1.5
    MINIMUM_DATA_LENGTH_AFTER_MOTION_REMOVAL = 250
    MAJORITY_THRESHOLD = 0.5
    MINIMUM_DATA_LENGTH_FOR_EVAL = 200
    TEMPERATURE_THRESHOLD = 26

    params = define_params_tdomain()

    final_labels_list = []
    for start in range(0, len(data), SLIDING_WINDOW_SIZE):
        end = start + WINDOW_SIZE
        if end > len(data):
            break
        data_window = data[start:end]

        temp = data_window[:,6]
        optical = data_window[:,1]
        optical_signal = np.array([np.arange(len(optical)), optical]).T
        accl_plot = data_window[:,2]
        accl_euclidean = data_window[:,2]
        xaccl = data_window[:,3]
        yaccl = data_window[:,4]
        zaccl = data_window[:,5]

        class_sensor_onskin_algo = DetectSensorOnskin(optical_signal, 'RR')
        class_sensor_onskin_algo.run_calculation_2()
        median_list_output_stdev = np.median(class_sensor_onskin_algo.list_output_stdev)
        if median_list_output_stdev > ON_OFF_SKIN_OPTICAL_THRESHOLD:
            opt_label = 1
        else:
            opt_label = 0
        if max(temp)/10 > TEMPERATURE_THRESHOLD:
            temp_label = 1
        else:
            temp_label = 0
        t_sensor = np.arange(len(optical_signal))
        t_activeness, activeness = calculate_activeness(xaccl, yaccl, zaccl, params)
        t_mva_accl, mva_accl = moving_average(t_sensor, accl_euclidean, params['window_mva'])
        if len(t_activeness) > 2:
            cut_start = int(t_activeness[0])
            cut_end = int(t_activeness[-1]+1)
            t_sensor = t_sensor[cut_start:cut_end]
            accl_euclidean = accl_euclidean[cut_start:cut_end]
            t_mva_accl = t_mva_accl[cut_start:cut_end]
            mva_accl = mva_accl[cut_start:cut_end]
            if 2 in activeness:
                index_to_remove = np.where(activeness == 2)[0]
                t_activeness = np.delete(t_activeness, index_to_remove)
                activeness = np.delete(activeness, index_to_remove)
                t_sensor = np.delete(t_sensor, index_to_remove)
                mva_accl = np.delete(mva_accl, index_to_remove)
                t_mva_accl = np.delete(t_mva_accl, index_to_remove)
                if len(mva_accl) < MINIMUM_DATA_LENGTH_FOR_EVAL:
                    accl_label = 1
                else:
                    start_chunk = 0
                    std_eval_chunks = []
                    for j in range(1, len(t_mva_accl)):
                        if t_mva_accl[j] - t_mva_accl[j-1] != 1:
                            chunk_to_eval = mva_accl[start_chunk:j]
                            std_eval_chunks.append(np.std(chunk_to_eval))
                            start_chunk = j
                    std_eval_chunks.append(np.std(mva_accl[start_chunk:]))
                    for std in std_eval_chunks:
                        if std > ON_OFF_SKIN_ACCL_THRESHOLD:
                            accl_label = 1
                            break
                        else:
                            accl_label = 0
            else:
                std_eval = np.std(mva_accl)
                if std_eval > ON_OFF_SKIN_ACCL_THRESHOLD:
                    accl_label = 1
                else:
                    accl_label = 0
        else:
            std_eval = np.std(mva_accl)
            if std_eval > ON_OFF_SKIN_ACCL_THRESHOLD:
                accl_label = 1
            else:
                accl_label = 0
        if accl_label == 1 and opt_label == 1 and temp_label == 1:
            final_labels_list.append(1)
        else:
            final_labels_list.append(0)
            # print('off skin')
    if len(final_labels_list) == 0:
        final_label = 0
    else:
        average_list = sum(final_labels_list)/len(final_labels_list)
        if average_list >= MAJORITY_THRESHOLD:
            final_label = 1
        else:
            final_label = 0
    # print(final_label)
    debug = {
        "accl_label": accl_label, 
        "opt_label": opt_label,
        "temp_label": temp_label
    }
    return final_label, debug





class DetectSensorSkinContactUsingTwoLightSources:

    def __init__(self, params=None):
        self.features = {}

        if params is None:
            self.params = self.init_params()
        else:
            self.params = params

    def init_params(self):
        return {
            "window_size": 750,
            "window_shift": 750,
            "window_mva": 5,
            "threshold": 20,
        }

    def determine_skin_contact_using_threshold(self, value=None, threshold=None):
        if value is None:
            # value = np.median(self.features["list_diff_ld_med"])
            value = self.features["ld_diff_med"]

        if threshold is None:
            threshold = self.params["threshold"]

        if np.isnan(value):
            return -1  # unknown
        else:
            if value > threshold:
                return 1  # on skin
            else:
                return 0  # off skin

    def determine_skin_contact_using_lda(self, X=None):

        cols = [
            "ld_diff",
            "ld_diff_mean",
            "ld_diff_med",
            "ld_diff_sd",
            "ld_diff_cv",
            "ld1_sd",
            "ld2_sd",
            "ld_corr",
            "ld1_corr",
            "ld2_corr",
            "ld_corr_mean",
            "ld_corr_med",
            "ld_corr_sd",
            "ld_corr_cv",
            "ld1_corr_mean",
            "ld1_corr_med",
            "ld1_corr_sd",
            "ld1_corr_cv",
            "ld2_corr_mean",
            "ld2_corr_med",
            "ld2_corr_sd",
            "ld2_corr_cv",
            "ld1_skewness",
            "ld1_kurtosis",
            "ld2_skewness",
            "ld2_kurtosis",
            "ppgq_motion_grade",
            "ppgq_quality_index",
            "ppgq_snr_ir_db",
            "ppgq_snr_red_db",
            "ppgq_pi_ir_pct",
            "ppgq_pi_red_pct",
            "ppgq_corr_red_ir",
            "ppgq_coh_fp",
            "ppgq_obf",
            "ppgq_fp_hz",
            "ppgq_std_logR",
        ]
        w = np.array(
            [
                1.34181933e-01,
                2.75194793e-03,
                -1.82880873e-01,
                1.16908073e00,
                -6.89369024e-02,
                -5.95870336e-01,
                3.45159198e-01,
                -2.59883788e00,
                -4.81282065e01,
                3.66408752e01,
                -2.59883788e00,
                7.14707272e00,
                -5.23275600e02,
                3.74826016e00,
                -4.81282065e01,
                5.15187252e01,
                -1.45467367e02,
                1.10923923e-04,
                3.66408752e01,
                -4.10303751e01,
                -6.43519618e01,
                -4.35307157e-06,
                1.67991037e00,
                -4.78459554e-01,
                1.10102224e00,
                -3.43392763e-01,
                -9.38220891e-01,
                -4.74643591e-02,
                1.09370600e00,
                2.73723919e-01,
                -5.95039527e00,
                2.30599674e00,
                -5.67359736e01,
                -2.46761367e01,
                -1.66236272e02,
                -7.83052608e00,
                -2.19002885e01,
            ]
        )
        b = 128.0663631722982
        lda_threshold = 20

        if X is None:
            X = []
            for key in cols:
                X = np.append(X, self.features[key])

        z = np.dot(X, w) + b
        y_pred_manual = 1 if z >= lda_threshold else 0
        return y_pred_manual

    def extract_ppg_quality_features(self, ld1, ld2):
        ppg_sqa = assess_ppg_quality(
            red=4096 - np.array(ld1), ir=4096 - np.array(ld2), return_dict=True
        )

        for k, v in ppg_sqa.items():
            self.features[f"ppgq_{k}"] = v

    # def estimate_skin_contact(self, ld1, ld2):
    def extract_features(self, ld1, ld2):

        SignalPreProcessing = PreProcessing()  # input to signal processing

        _, val_ld1 = SignalPreProcessing.moving_average_filter(
            np.arange(len(ld1)), ld1, self.params["window_mva"]
        )
        _, val_ld2 = SignalPreProcessing.moving_average_filter(
            np.arange(len(ld2)), ld2, self.params["window_mva"]
        )

        list_ld_diff = np.abs(val_ld1 - val_ld2)
        list_ld_diff_mean = []
        list_ld_diff_med = []
        list_ld_diff_sd = []
        list_ld_diff_cv = []  # CV = (Standard Deviation / Mean) × 100%

        list_ld1_min = []
        list_ld1_max = []
        list_ld1_min_to_max = []
        list_ld1_p2p = []

        list_ld2_min = []
        list_ld2_max = []
        list_ld2_min_to_max = []
        list_ld2_p2p = []

        list_ld1_sd = []
        list_ld1_mean = []
        list_ld1_cv = []

        list_ld2_sd = []
        list_ld2_mean = []
        list_ld2_cv = []

        list_ld_corr = []
        list_ld1_corr = []
        list_ld2_corr = []

        list_ld1_skewness = []
        list_ld1_kurtosis = []

        list_ld2_skewness = []
        list_ld2_kurtosis = []

        sawtooth_template = generate_sawtooth_template(
            self.params["window_size"], frequency=1, amplitude=1, sampling_rate=25
        )

        for window_diff_ld, window_val_ld1, window_val_ld2 in sliding_window_multi(
            self.params["window_size"],
            self.params["window_shift"],
            list_ld_diff.reshape(-1, 1),
            val_ld1.reshape(-1, 1),
            val_ld2.reshape(-1, 1),
        ):

            list_ld_diff_mean.append(np.mean(window_diff_ld))
            list_ld_diff_med.append(np.median(window_diff_ld))
            list_ld_diff_sd.append(np.std(window_diff_ld))
            list_ld_diff_cv.append((list_ld_diff_sd[-1] / list_ld_diff_mean[-1]) * 100)

            list_ld1_min.append(np.min(window_val_ld1 - np.mean(window_val_ld1)))
            list_ld1_max.append(np.max(window_val_ld1 - np.mean(window_val_ld1)))
            list_ld1_min_to_max.append(list_ld1_min[-1] / list_ld1_max[-1])
            list_ld1_p2p.append(
                (list_ld1_max[-1] - list_ld1_min[-1]) / list_ld1_max[-1]
            )

            list_ld2_min.append(np.min(window_val_ld2 - np.mean(window_val_ld2)))
            list_ld2_max.append(np.max(window_val_ld2 - np.mean(window_val_ld2)))
            list_ld2_min_to_max.append(list_ld2_min[-1] / list_ld2_max[-1])
            list_ld2_p2p.append(
                (list_ld2_max[-1] - list_ld2_min[-1]) / list_ld2_max[-1]
            )

            list_ld1_sd.append(np.std(window_val_ld1))
            list_ld1_mean.append(np.mean(window_val_ld1))
            list_ld1_cv.append((list_ld1_sd[-1] / list_ld1_mean[-1]) * 100)

            list_ld2_sd.append(np.std(window_val_ld2))
            list_ld2_mean.append(np.mean(window_val_ld2))
            list_ld2_cv.append((list_ld2_sd[-1] / list_ld2_mean[-1]) * 100)

            # temp_corr = compute_correlation(sawtooth_template, (window_val_ld1-np.mean(window_val_ld1)).reshape(-1))
            list_ld_corr.append(
                compute_correlation(
                    window_val_ld1.reshape(-1), window_val_ld2.reshape(-1)
                )
            )
            list_ld1_corr.append(
                compute_correlation(sawtooth_template, window_val_ld1.reshape(-1))
            )
            list_ld2_corr.append(
                compute_correlation(sawtooth_template, window_val_ld2.reshape(-1))
            )

            # list_corr_mean.append(np.mean(temp_corr))
            # list_corr_med.append(np.median(temp_corr))
            # list_corr_sd.append(np.std(temp_corr))
            # list_corr_cv.append(np.std(temp_corr) / np.mean(temp_corr) * 100)
            # list_corr_log_mean.append(np.log(np.mean(temp_corr)))

            list_ld1_skewness.append(
                float(_scipy_skew(window_val_ld1, bias=False, nan_policy="omit"))
            )
            list_ld1_kurtosis.append(
                float(
                    _scipy_kurtosis(
                        window_val_ld1, fisher=True, bias=False, nan_policy="omit"
                    )
                )
            )

            list_ld2_skewness.append(
                float(_scipy_skew(window_val_ld2, bias=False, nan_policy="omit"))
            )
            list_ld2_kurtosis.append(
                float(
                    _scipy_kurtosis(
                        window_val_ld2, fisher=True, bias=False, nan_policy="omit"
                    )
                )
            )

        self.features_list = {
            "ld_diff": list_ld_diff,
            "ld_diff_mean": list_ld_diff_mean,
            "ld_diff_med": list_ld_diff_med,
            "ld_diff_sd": list_ld_diff_sd,
            "ld_diff_cv": list_ld_diff_cv,
            "ld1_min": list_ld1_min,
            "ld1_max": list_ld1_max,
            "ld1_min_to_max": list_ld1_min_to_max,
            "ld1_p2p": list_ld1_p2p,
            "ld2_min": list_ld2_min,
            "ld2_max": list_ld2_max,
            "ld2_min_to_max": list_ld2_min_to_max,
            "ld2_p2p": list_ld2_p2p,
            "ld1_sd": list_ld1_sd,
            "ld1_mean": list_ld1_mean,
            "ld1_cv": list_ld1_cv,
            "ld2_sd": list_ld2_sd,
            "ld2_mean": list_ld2_mean,
            "ld2_cv": list_ld2_cv,
            "ld_corr": list_ld_corr,
            "ld1_corr": list_ld1_corr,
            "ld2_corr": list_ld2_corr,
            "ld1_skewness": list_ld1_skewness,
            "ld1_kurtosis": list_ld1_kurtosis,
            "ld2_skewness": list_ld2_skewness,
            "ld2_kurtosis": list_ld2_kurtosis,
        }

        for key in self.features_list.keys():
            self.features[key] = np.mean(self.features_list[key.replace("list_", "")])

        list_cols_extra_features = [
            "ld_corr",
            "ld1_corr",
            "ld2_corr",
        ]

        for key in list_cols_extra_features:
            self.features[f"{key}_mean"] = np.mean(self.features_list[key])
            self.features[f"{key}_med"] = np.median(self.features_list[key])
            self.features[f"{key}_sd"] = np.std(self.features_list[key])
            self.features[f"{key}_cv"] = (
                np.std(self.features_list[key]) / np.mean(self.features_list[key]) * 100
            )
