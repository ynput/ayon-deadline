import os
import copy
from pathlib import Path
from dataclasses import dataclass, field, asdict

import clique

from ayon_core.pipeline import AYONPyblishPluginMixin

from ayon_core.pipeline.publish import PublishError
from ayon_deadline import abstract_submit_deadline


@dataclass
class MaxPluginInfo(object):
    SceneFile: str = field(default=None)   # Input
    Version: str = field(default=None)  # Mandatory for Deadline
    SaveFile: bool = field(default=True)
    IgnoreInputs: bool = field(default=True)


class MaxSubmitDeadline(abstract_submit_deadline.AbstractSubmitDeadline,
                        AYONPyblishPluginMixin):

    label = "Submit Render to Deadline"
    hosts = ["max"]
    families = ["maxrender"]
    targets = ["local"]
    settings_category = "deadline"

    def get_job_info(self, job_info=None):

        instance = self._instance
        job_info.Plugin = instance.data.get("plugin") or "3dsmax"

        job_info.EnableAutoTimeout = True
        # already collected explicit values for rendered Frames
        if not job_info.Frames:
            # Deadline requires integers in frame range
            start_frame = instance.data["frameStart"]
            end_frame = instance.data["frameEnd"]
            job_info.Frames = f"{int(start_frame)}-{int(end_frame)}"

        return job_info

    def get_plugin_info(self):
        instance = self._instance

        plugin_info = MaxPluginInfo(
            SceneFile=self.scene_path,
            Version=instance.data["maxversion"],
            SaveFile=True,
            IgnoreInputs=True
        )

        plugin_payload = asdict(plugin_info)

        return plugin_payload

    def process(self, instance):
        if not instance.data["farm"]:
            self.log.debug("Render on farm is disabled. "
                           "Skipping deadline submission.")
            return

        self._apply_frames_to_fix(instance)
        super().process(instance)

    def _apply_frames_to_fix(self, instance):
        """Render only the frames to fix, reuse the others from last version.

        Sets the same job info as 'Use Custom Frames: Reuse from Last
        Version'. The 3ds Max addon collects 'frames_to_render' within the
        custom frames, if any.
        """
        frames_to_render = instance.data.get("frames_to_render")
        if not frames_to_render:
            return

        expected_frames = (
            instance.data.get("customFrameRange")
            or instance.data["expectedFrameRange"]
        )
        if set(expected_frames).issubset(frames_to_render):
            # Nothing can be reused, render the full frame range
            return

        job_info = instance.data["deadline"]["job_info"]
        job_info.Frames = clique.Collection(
            "", "", 0, indexes=set(frames_to_render)
        ).format("{ranges}").replace(" ", "")
        job_info.reuse_last_version = True
        self.log.info("Rendering only frames to fix: %s", job_info.Frames)

    def process_submission(self):

        instance = self._instance
        filepath = instance.context.data["currentFile"]

        files = instance.data["expectedFiles"]
        if not files:
            raise PublishError("No Render Elements found!")
        first_file = next(self._iter_expected_files(files))
        output_dir = Path(first_file).parent.as_posix()
        instance.data["outputDir"] = output_dir

        filename = os.path.basename(filepath)

        payload_data = {
            "filename": filename,
            "dirname": output_dir
        }

        self.log.debug("Submitting 3dsMax render..")
        project_settings = instance.context.data["project_settings"]
        auth = self._instance.data["deadline"]["auth"]
        verify = self._instance.data["deadline"]["verify"]
        payload = self._use_published_name(payload_data, project_settings)
        job_info, plugin_info = payload
        self.submit(
            self.assemble_payload(job_info, plugin_info),
            auth=auth,
            verify=verify
        )

    def _use_published_name(self, data, project_settings):
        # Not all hosts can import these modules.
        from ayon_max.api.lib import (
            get_current_renderer,
            get_multipass_setting
        )
        from pymxs import runtime as rt
        instance = self._instance
        job_info = copy.deepcopy(self.job_info)
        plugin_info = copy.deepcopy(self.plugin_info)
        plugin_data = {}
        renderer = instance.data["renderer"]
        multipass = get_multipass_setting(renderer, project_settings)
        if multipass:
            plugin_data["DisableMultipass"] = 0
        else:
            plugin_data["DisableMultipass"] = 1

        files = instance.data.get("expectedFiles")
        if not files:
            raise PublishError("No render elements found")
        first_file = next(self._iter_expected_files(files), None)
        if first_file is None:
            raise PublishError(
                "No expected render files found. When V-Ray renders with "
                "separate render channels the scene needs at least one render "
                "element, otherwise there is nothing to render to."
            )

        # as 3dsmax has version with different languages
        plugin_data["Language"] = "ENU"
        camera_tag = instance.data.get("cameraFilenameTag", "")
        renderer_class = get_current_renderer()

        renderer = str(renderer_class).split(":")[0]
        plugin_data = self._collect_render_output(
            renderer, project_settings, plugin_data, camera=camera_tag
        )
        if renderer == "Redshift_Renderer":
            plugin_data["redshift_SeparateAovFiles"] = instance.data.get(
                "separateAovFiles")

        elif renderer.startswith("V_Ray_"):
            # enable this so that V-Ray frame buffer shows up
            plugin_data["ShowFrameBuffer"] = True

        if instance.data["cameras"]:
            camera = instance.data["cameras"][0]
            plugin_info["Camera0"] = camera
            plugin_info["Camera"] = camera
            plugin_info["Camera1"] = camera

        plugin_info["RenderWidth"] = instance.data.get(
            "resolutionWidth", rt.renderWidth)
        plugin_info["RenderHeight"] = instance.data.get(
            "resolutionHeight", rt.renderHeight)

        published_workfile = os.path.basename(plugin_info["SceneFile"])
        plugin_info["PostLoadScript"] = self.tmp_pre_load_max_script(
            instance.data["expectedFiles"],
            instance.data["original_workfile_pattern"],
            os.path.splitext(published_workfile)[0],
            camera_tag=camera_tag,
        )
        self.log.debug("plugin data:{}".format(plugin_data))
        plugin_info.update(plugin_data)

        return job_info, plugin_info

    @staticmethod
    def _collect_render_output(
        renderer, project_settings, plugin_data, camera=""
    ):
        """Collect the render element output paths for the Deadline plugin.

        The paths come from `RenderProducts` so the submission reuses the
        naming the publish expects for the render elements (V-Ray split
        filename, Redshift/Scanline element filenames, ...). Entries without a
        filename are skipped: an undefined filename makes the 3ds Max render
        task fail with "Unable to convert: undefined to type: String".

        Args:
            renderer (str): The name of the current renderer.
            project_settings (dict): The project settings.
            plugin_data (dict): The dictionary to populate with output paths.
            camera (str, optional): Sanitized camera tag to include in element
                filenames when rendering per camera. Defaults to "".

        Returns:
            dict: Updated plugin_data with render output paths.

        """
        from ayon_max.api.lib_renderproducts import RenderProducts
        from pymxs import runtime as rt

        products = RenderProducts(project_settings)
        image_format = products.image_format()
        # Build the expected files for a reference frame and turn the trailing
        # frame number into the Deadline frame padding token. Only the trailing
        # token is replaced, a "0000" elsewhere in the path (version folder,
        # element name, ...) is left untouched.
        reference_frame = 0
        frame_token = f"{reference_frame:04d}"
        expected_by_element = {}
        for element_name, filepath in (
                products.get_render_element_and_filepath(image_format)):
            if not element_name or not filepath:
                continue
            expected_files = products.get_expected_files(
                filepath, [reference_frame], element_name, renderer,
                camera=camera,
            )
            if not expected_files:
                continue
            expected_path = Path(expected_files[0])
            frame_suffix = f"{frame_token}{expected_path.suffix}"
            if not expected_path.name.endswith(frame_suffix):
                continue
            pattern = (
                f"{expected_path.name[:-len(frame_suffix)]}"
                f"####{expected_path.suffix}"
            )
            expected_by_element[element_name] = (
                expected_path.parent / pattern).as_posix()

        # Only pass entries for render elements that exist in the scene, the
        # Deadline plugin maps them by their render element index.
        element_mgr = rt.maxOps.GetCurRenderElementMgr()
        for index in range(element_mgr.NumRenderElements()):
            element = element_mgr.GetRenderElement(index)
            if not element:
                continue
            element_name = str(element).split(":")[-1]
            filename = expected_by_element.get(element_name)
            if filename:
                plugin_data[f"RenderElementOutputFilename{index}"] = filename

        return plugin_data

    @staticmethod
    def _iter_expected_files(exp):
        if isinstance(exp[0], dict):
            for _aov, files in exp[0].items():
                for file in files:
                    yield file
        else:
            for file in exp:
                yield file

    def tmp_pre_load_max_script(
            self,
            expected_files: dict,
            original_workfile: str,
            publish_workfile: str,
            camera_tag: str = "",
        ) -> str:
        """Temporary function to provide pre-load maxscript for deadline
        submission. This is a workaround for Deadline issue where it
        doesn't load the scene properly before rendering.

        Args:
            expected_files (dict): A dictionary of expected rendered files.
            original_workfile (str): The original workfile name pattern.
            publish_workfile (str): The published workfile name pattern.
            camera_tag (str, optional): Sanitized camera tag to append to
                render output filenames for per-camera jobs. Defaults to "".

        Returns:
            str: Maxscript code as a string.
        """

        max_script = f"""
    fn AppendCameraTag filepath camera_tag =
    (
        if camera_tag == "" or filepath == undefined or filepath == "" do return filepath
        dir_path = getFilenamePath filepath
        file_stem = getFilenameFile filepath
        file_ext = getFilenameType filepath
        has_trailing_dot = (file_stem.count > 0 and file_stem[file_stem.count] == ".")
        while file_stem.count > 0 and file_stem[file_stem.count] == "." do
        (
            file_stem = substring file_stem 1 (file_stem.count - 1)
        )
        suffix = if has_trailing_dot then "." else ""
        return dir_path + file_stem + "." + camera_tag + suffix + file_ext
    )

    fn PublishWorkfileRenderOutput =
    (
        rendererName = renderers.production as string
        original_workfile = "{original_workfile}"
        publish_workfile = "{publish_workfile}"
        camera_tag = "{camera_tag}"

        if matchPattern rendererName pattern:"V_Ray*" then
        (
            if matchPattern rendererName pattern:"*GPU*" then
            (
                if renderers.production.V_Ray_settings.output_saverawfile do
                (
                    if renderers.production.V_Ray_settings.output_rawfilename != undefined do
                    (
                        original_filename = renderers.production.V_Ray_settings.output_rawfilename
                        new_filename = substituteString original_filename original_workfile publish_workfile
                        renderers.production.V_Ray_settings.output_rawfilename = AppendCameraTag new_filename camera_tag
                    )
                )

                if renderers.production.V_Ray_settings.output_splitgbuffer do
                (
                    if renderers.production.V_Ray_settings.output_splitfilename != undefined do
                    (
                        original_Aovfilename = renderers.production.V_Ray_settings.output_splitfilename
                        new_aovfilename = substituteString original_Aovfilename original_workfile publish_workfile
                        renderers.production.V_Ray_settings.output_splitfilename = AppendCameraTag new_aovfilename camera_tag
                    )
                )
            )
            else
            (
                if renderers.production.output_saverawfile do
                (
                    if renderers.production.output_rawfilename != undefined do
                    (
                        original_filename = renderers.production.output_rawfilename
                        new_filename = substituteString original_filename original_workfile publish_workfile
                        renderers.production.output_rawfilename = AppendCameraTag new_filename camera_tag
                    )
                )

                if renderers.production.output_splitgbuffer do
                (
                    if renderers.production.output_splitfilename != undefined do
                    (
                        original_Aovfilename = renderers.production.output_splitfilename
                        new_aovfilename = substituteString original_Aovfilename original_workfile publish_workfile
                        renderers.production.output_splitfilename = AppendCameraTag new_aovfilename camera_tag
                    )
                )
            )
        )
        else if matchPattern rendererName pattern:"Arnold*" then (
            original_filename = rendOutputFilename
            new_filename = substituteString original_filename original_workfile publish_workfile
            rendOutputFilename = AppendCameraTag new_filename camera_tag
            aovmgr = renderers.production.AOVManager
            original_arnold_filename = aovmgr.outputPath
            new_arnold_filename = substituteString original_arnold_filename original_workfile publish_workfile
            aovmgr.outputPath = new_arnold_filename
            if camera_tag != "" and aovmgr.drivers != undefined do
            (
                for d in aovmgr.drivers do
                (
                    if d.filenameSuffix != undefined and d.filenameSuffix != "" do
                    (
                        s = d.filenameSuffix
                        while s.count > 0 and s[s.count] == "." do
                        (
                            s = substring s 1 (s.count - 1)
                        )
                        d.filenameSuffix = s + "." + camera_tag + "."
                    )
                )
            )

        )
        else
        (
            original_filename = rendOutputFilename
            new_filename = substituteString original_filename original_workfile publish_workfile
            rendOutputFilename = AppendCameraTag new_filename camera_tag

            rnMgr = maxOps.GetCurRenderElementMgr()
            if rnMgr != undefined do
            (
                for i = 0 to rnMgr.numrenderelements()-1 do
                (
                    re = rnMgr.getrenderelement i
                    if re.enabled do
                    (
                        originAovfilename = rnMgr.GetRenderElementFileName i
                        if originAovfilename != undefined and originAovfilename != "" do
                        (
                            newAovfilename = substituteString originAovfilename original_workfile publish_workfile
                            rnMgr.SetRenderElementFileName i (AppendCameraTag newAovfilename camera_tag)
                        )
                    )
                )
            )
        )

        return true
    )

    -- Execute the function
    renderOutputPublish = PublishWorkfileRenderOutput()

    """  # noqa: E501
        first_file = next(self._iter_expected_files(expected_files))
        render_dir = Path(os.path.dirname(first_file))
        render_dir.mkdir(parents=True, exist_ok=True)
        script_name = (
            f"pre_load_max_script_{camera_tag}.ms"
            if camera_tag
            else "pre_load_max_script.ms"
        )
        script_path = render_dir / script_name
        script_path = os.path.normpath(script_path.as_posix())

        try:
            with open(script_path, "w") as script_file:
                script_file.write(max_script)
            print(f"Temporary pre-load maxscript created at: {script_path}")
            return script_path

        except Exception as e:
            raise RuntimeError(f"Error creating maxscript file: {str(e)}")
